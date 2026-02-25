package ua.shuliak.samsa.core.service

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

    override fun acquire(groupId: GroupId, holderId: HolderId, waitTimeout: Duration?): Lease? {
        val claimed = repository.claimFirstFree(groupId) { it.acquire(holderId, timeProvider.now()) }
        if (claimed != null) {
            listeners.notify(LeaseAcquired(claimed.groupId, claimed.staticMemberId, holderId))
            return claimed
        }

        if (waitTimeout == null) return null

        val handed = waitQueue.await(groupId, holderId, waitTimeout) ?: return null
        listeners.notify(LeaseAcquired(handed.groupId, handed.staticMemberId, holderId))
        return handed
    }

    override fun register(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId): Lease {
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
            throw LeaseAlreadyExistsException(groupId, memberId)
        }
        listeners.notify(LeaseAcquired(groupId, memberId, holderId))
        return lease
    }

    override fun release(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId) {
        val released = repository.updateIfPresent(groupId, memberId) { current ->
            if (!current.isHeldBy(holderId)) {
                throw UnauthorizedReleaseException(memberId, holderId)
            }
            current.release()
        } ?: throw LeaseNotFoundException(groupId, memberId)

        listeners.notify(LeaseReleased(groupId, memberId, holderId))
        waitQueue.tryHandOff(groupId) { waitingHolderId ->
            repository.claimFirstFree(groupId) { it.acquire(waitingHolderId, timeProvider.now()) }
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
                expiredHolder?.let { listeners.notify(LeaseExpired(candidate.groupId, candidate.staticMemberId, it)) }
                waitQueue.tryHandOff(candidate.groupId) { waitingHolderId ->
                    repository.claimFirstFree(candidate.groupId) { it.acquire(waitingHolderId, timeProvider.now()) }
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
