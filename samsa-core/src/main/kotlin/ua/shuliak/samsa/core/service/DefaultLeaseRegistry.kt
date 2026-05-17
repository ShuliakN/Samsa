package ua.shuliak.samsa.core.service

import java.time.Duration
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.core.exception.LeaseAlreadyExistsException
import ua.shuliak.samsa.core.exception.LeaseNotFoundException
import ua.shuliak.samsa.core.exception.UnauthorizedReleaseException
import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.Lease
import ua.shuliak.samsa.core.model.LeaseStatus
import ua.shuliak.samsa.core.model.StaticMemberId
import ua.shuliak.samsa.core.port.LeaseRepository
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.port.WaitQueue

class DefaultLeaseRegistry(
    private val repository: LeaseRepository,
    private val waitQueue: WaitQueue,
    private val timeProvider: TimeProvider,
    private val defaultTtl: Duration,
    private val removalThreshold: Duration,
) : LeaseRegistry {

    private val log = LoggerFactory.getLogger(DefaultLeaseRegistry::class.java)

    override fun acquire(groupId: GroupId, holderId: HolderId, waitTimeout: Duration?): Lease? {
        log.info("[LEASE] Acquire requested: group={}, holder={}, waitTimeout={}", groupId, holderId, waitTimeout)
        val startMs = System.currentTimeMillis()

        val claimed = repository.claimFirstFree(groupId) { it.acquire(holderId, timeProvider.now()) }
        if (claimed != null) {
            val elapsed = System.currentTimeMillis() - startMs
            log.info(
                "[LEASE] Acquire succeeded (immediate free): group={}, holder={}, memberId={}, elapsed={}ms",
                groupId, holderId, claimed.staticMemberId, elapsed
            )
            return claimed
        }

        if (waitTimeout == null) {
            log.info("[LEASE] Acquire failed (no free, no wait): group={}, holder={}", groupId, holderId)
            return null
        }

        log.info(
            "[LEASE] No free lease, entering wait queue: group={}, holder={}, timeout={}",
            groupId,
            holderId,
            waitTimeout
        )
        val handed = waitQueue.await(groupId, holderId, waitTimeout)
        val elapsed = System.currentTimeMillis() - startMs
        if (handed != null) {
            log.info(
                "[LEASE] Acquire succeeded (via handoff): group={}, holder={}, memberId={}, waited={}ms",
                groupId, holderId, handed.staticMemberId, elapsed
            )
        } else {
            log.warn("[LEASE] Acquire timed out: group={}, holder={}, waited={}ms", groupId, holderId, elapsed)
        }
        return handed
    }

    override fun register(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId): Lease {
        log.info("[LEASE] Register requested: group={}, memberId={}, holder={}", groupId, memberId, holderId)
        val lease = createLease(memberId, groupId, holderId)
        val isSaved = repository.saveIfAbsent(lease)
        if (isSaved) {
            log.info("[LEASE] Register succeeded: group={}, memberId={}, holder={}", groupId, memberId, holderId)
            return lease
        }
        val existing = repository.findByGroupAndMemberId(groupId, memberId)
        if (existing != null && existing.holderId == holderId) {
            log.info("[LEASE] Register idempotent (same holder reclaiming): group={}, memberId={}, holder={}", groupId, memberId, holderId)
            return existing
        }
        log.warn("[LEASE] Register failed (already exists): group={}, memberId={}", groupId, memberId)
        throw LeaseAlreadyExistsException(groupId, memberId)
    }

    private fun createLease(
        memberId: StaticMemberId,
        groupId: GroupId,
        holderId: HolderId,
    ): Lease {
        val now = timeProvider.now()
        return Lease(
            staticMemberId = memberId,
            groupId = groupId,
            status = LeaseStatus.LEASED,
            holderId = holderId,
            leasedAt = now,
            lastHeartbeat = now,
            ttl = defaultTtl
        )
    }

    override fun release(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId) {
        log.info("[LEASE] Release requested: group={}, memberId={}, holder={}", groupId, memberId, holderId)

        repository.updateIfPresent(groupId, memberId) { current ->
            if (!current.isHeldBy(holderId)) {
                throw UnauthorizedReleaseException(memberId, holderId)
            }
            current.release(timeProvider.now())
        } ?: throw LeaseNotFoundException(groupId, memberId)

        doHandOff(groupId)
    }

    override fun heartbeat(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId) {
        repository.updateIfPresent(groupId, memberId) { current ->
            if (!current.isHeldBy(holderId)) {
                throw UnauthorizedReleaseException(memberId, holderId)
            }
            current.heartbeat(timeProvider.now())
        } ?: throw LeaseNotFoundException(groupId, memberId)
    }

    override fun expireStaleLeases(): List<Lease> {
        val now = timeProvider.now()
        val candidates = repository.findAllExpired(now)
        if (candidates.isNotEmpty()) {
            log.info("[LEASE] Expiration check found {} candidates", candidates.size)
        }
        return candidates.mapNotNull { candidate ->
            var expiredHolder: HolderId? = null
            val released = repository.updateIfPresent(candidate.groupId, candidate.staticMemberId) { current ->
                if (!current.isExpired(now)) {
                    return@updateIfPresent current
                }
                expiredHolder = current.requireHolder()
                current.expire()
            }
            if (released?.isFree() == true) {
                log.info(
                    "[LEASE] Lease expired: group={}, memberId={}, previousHolder={}",
                    candidate.groupId, candidate.staticMemberId, expiredHolder
                )
                doHandOff(candidate.groupId)
                released
            } else {
                null
            }
        }
    }

    override fun removeStaleEntries(): List<Lease> {
        val now = timeProvider.now()
        val candidates = repository.findAllForRemoval(now, removalThreshold)
        if (candidates.isNotEmpty()) {
            log.info("[LEASE] Removal check found {} candidates", candidates.size)
        }
        return candidates.mapNotNull { candidate ->
            val expectedHeartbeat = candidate.lastHeartbeat ?: return@mapNotNull null
            val removed = repository.removeIfStale(candidate.groupId, candidate.staticMemberId, expectedHeartbeat)
            if (removed) {
                val inactiveFor = Duration.between(expectedHeartbeat, now)
                log.info(
                    "[LEASE] Lease removed: group={}, memberId={}, lastHeartbeat={}, inactiveFor={}",
                    candidate.groupId, candidate.staticMemberId, expectedHeartbeat, inactiveFor
                )
                candidate
            } else {
                null
            }
        }
    }

    private fun doHandOff(groupId: GroupId): Boolean {
        var lease: Lease? = null
        val wasHanded = waitQueue.tryHandOff(groupId) { waitingHolderId ->
            repository.claimFirstFree(groupId) { freeLease ->
                freeLease.acquire(waitingHolderId, timeProvider.now()).also {
                    lease = it
                }
            }
        }
        if (wasHanded) {
            log.info(
                "[LEASE] Handoff succeeded after expiry: group={}, holder={}, staticMemberId={}",
                lease?.groupId, lease?.holderId, lease?.staticMemberId
            )
        }
        return wasHanded
    }
}
