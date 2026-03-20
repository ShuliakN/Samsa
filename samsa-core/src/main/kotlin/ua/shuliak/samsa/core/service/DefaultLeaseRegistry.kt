package ua.shuliak.samsa.core.service

import org.slf4j.LoggerFactory
import ua.shuliak.samsa.core.event.LeaseAcquired
import ua.shuliak.samsa.core.event.LeaseEvent
import ua.shuliak.samsa.core.event.LeaseEventListener
import ua.shuliak.samsa.core.event.LeaseExpired
import ua.shuliak.samsa.core.event.LeaseReleased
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
import java.time.Duration

class DefaultLeaseRegistry(
    private val repository: LeaseRepository,
    private val waitQueue: WaitQueue,
    private val timeProvider: TimeProvider,
    private val defaultTtl: Duration,
    private val listeners: List<LeaseEventListener> = emptyList()
) : LeaseRegistry {

    private val log = LoggerFactory.getLogger(DefaultLeaseRegistry::class.java)

    override fun acquire(groupId: GroupId, holderId: HolderId, waitTimeout: Duration?): Lease? {
        log.info("[LEASE] Acquire requested: group={}, holder={}, waitTimeout={}", groupId, holderId, waitTimeout)
        val startMs = System.currentTimeMillis()

        val claimed = repository.claimFirstFree(groupId) { it.acquire(holderId, timeProvider.now()) }
        if (claimed != null) {
            val elapsed = System.currentTimeMillis() - startMs
            log.info("[LEASE] Acquire succeeded (immediate free): group={}, holder={}, memberId={}, elapsed={}ms",
                groupId, holderId, claimed.staticMemberId, elapsed)
            listeners.notify(LeaseAcquired(claimed.groupId, claimed.staticMemberId, holderId))
            return claimed
        }

        if (waitTimeout == null) {
            log.info("[LEASE] Acquire failed (no free, no wait): group={}, holder={}", groupId, holderId)
            return null
        }

        log.info("[LEASE] No free lease, entering wait queue: group={}, holder={}, timeout={}", groupId, holderId, waitTimeout)
        val handed = waitQueue.await(groupId, holderId, waitTimeout)
        val elapsed = System.currentTimeMillis() - startMs
        if (handed != null) {
            log.info("[LEASE] Acquire succeeded (via handoff): group={}, holder={}, memberId={}, waited={}ms",
                groupId, holderId, handed.staticMemberId, elapsed)
            listeners.notify(LeaseAcquired(handed.groupId, handed.staticMemberId, holderId))
        } else {
            log.warn("[LEASE] Acquire timed out: group={}, holder={}, waited={}ms", groupId, holderId, elapsed)
        }
        return handed
    }

    override fun register(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId): Lease {
        log.info("[LEASE] Register requested: group={}, memberId={}, holder={}", groupId, memberId, holderId)
        val now = timeProvider.now()
        val lease = Lease(
            staticMemberId = memberId,
            groupId = groupId,
            status = LeaseStatus.LEASED,
            holderId = holderId,
            leasedAt = now,
            lastHeartbeat = now,
            ttl = defaultTtl
        )
        if (!repository.saveIfAbsent(lease)) {
            log.warn("[LEASE] Register failed (already exists): group={}, memberId={}", groupId, memberId)
            throw LeaseAlreadyExistsException(groupId, memberId)
        }
        log.info("[LEASE] Register succeeded: group={}, memberId={}, holder={}", groupId, memberId, holderId)
        listeners.notify(LeaseAcquired(groupId, memberId, holderId))
        return lease
    }

    override fun release(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId) {
        log.info("[LEASE] Release requested: group={}, memberId={}, holder={}", groupId, memberId, holderId)
        val startMs = System.currentTimeMillis()

        val released = repository.updateIfPresent(groupId, memberId) { current ->
            if (!current.isHeldBy(holderId)) {
                throw UnauthorizedReleaseException(memberId, holderId)
            }
            current.release()
        }

        if (released == null) {
            // Lease unknown to this server instance (e.g. after server restart with in-memory storage).
            // Register it as FREE so waiters can be handed off.
            log.warn("[LEASE] Lease not found on server, creating as FREE for handoff: group={}, memberId={}, holder={}", groupId, memberId, holderId)
            val freeLease = Lease(
                staticMemberId = memberId,
                groupId = groupId,
                status = LeaseStatus.FREE,
                ttl = defaultTtl
            )
            repository.save(freeLease)
        }

        listeners.notify(LeaseReleased(groupId, memberId, holderId))

        val waitingCount = waitQueue.waitingCount(groupId)
        log.info("[LEASE] Lease freed: group={}, memberId={}, holder={}, waitersInQueue={}",
            groupId, memberId, holderId, waitingCount)

        val handedOff = waitQueue.tryHandOff(groupId) { waitingHolderId ->
            repository.claimFirstFree(groupId) { it.acquire(waitingHolderId, timeProvider.now()) }
        }
        val elapsed = System.currentTimeMillis() - startMs
        if (handedOff) {
            log.info("[LEASE] Handoff succeeded after release: group={}, memberId={}, elapsed={}ms", groupId, memberId, elapsed)
        } else {
            log.info("[LEASE] No handoff after release (no waiters): group={}, memberId={}, elapsed={}ms", groupId, memberId, elapsed)
        }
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
                current.release()
            }
            if (released != null && released.isFree()) {
                log.info("[LEASE] Lease expired: group={}, memberId={}, previousHolder={}",
                    candidate.groupId, candidate.staticMemberId, expiredHolder)
                expiredHolder?.let { listeners.notify(LeaseExpired(candidate.groupId, candidate.staticMemberId, it)) }
                val handedOff = waitQueue.tryHandOff(candidate.groupId) { waitingHolderId ->
                    repository.claimFirstFree(candidate.groupId) { it.acquire(waitingHolderId, timeProvider.now()) }
                }
                if (handedOff) {
                    log.info("[LEASE] Handoff succeeded after expiry: group={}, memberId={}", candidate.groupId, candidate.staticMemberId)
                }
                released
            } else {
                null
            }
        }
    }

    // --- Extensions ---

    private fun List<LeaseEventListener>.notify(event: LeaseEvent) =
        forEach { it.onEvent(event) }
}
