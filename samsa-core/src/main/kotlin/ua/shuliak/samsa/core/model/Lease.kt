package ua.shuliak.samsa.core.model

import java.time.Duration
import java.time.Instant

data class Lease(
    val staticMemberId: StaticMemberId,
    val groupId: GroupId,
    val status: LeaseStatus = LeaseStatus.FREE,
    val holderId: HolderId? = null,
    val leasedAt: Instant? = null,
    val lastHeartbeat: Instant? = null,
    val ttl: Duration
) {

    fun isFree(): Boolean = status == LeaseStatus.FREE

    fun isLeased(): Boolean = status == LeaseStatus.LEASED

    fun isExpired(now: Instant): Boolean {
        if (!isLeased()) return false
        val lastSignal = lastHeartbeat ?: leasedAt ?: return false
        return now.isAfter(lastSignal.plus(ttl))
    }

    fun isHeldBy(holderId: HolderId): Boolean =
        isLeased() && this.holderId == holderId

    fun requireHolder(): HolderId =
        holderId ?: error("Lease $staticMemberId has no holder")

    fun acquire(holderId: HolderId, now: Instant): Lease {
        check(isFree()) { "Cannot acquire lease that is not FREE" }
        return copy(
            status = LeaseStatus.LEASED,
            holderId = holderId,
            leasedAt = now,
            lastHeartbeat = now
        )
    }

    fun release(now: Instant): Lease {
        check(isLeased()) { "Cannot release lease that is not LEASED" }
        return copy(
            status = LeaseStatus.FREE,
            holderId = null,
            leasedAt = null,
            lastHeartbeat = now
        )
    }

    fun expire(): Lease {
        check(isLeased()) { "Cannot expire lease that is not LEASED" }
        return copy(
            status = LeaseStatus.FREE,
            holderId = null,
            leasedAt = null
        )
    }

    fun heartbeat(now: Instant): Lease {
        check(isLeased()) { "Cannot heartbeat lease that is not LEASED" }
        return copy(lastHeartbeat = now)
    }

    fun isEligibleForRemoval(now: Instant, removalThreshold: Duration): Boolean {
        val lastSignal = lastHeartbeat ?: leasedAt ?: return false
        return now.isAfter(lastSignal.plus(removalThreshold))
    }
}
