package ua.shuliak.samsa.core.port

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.Lease
import ua.shuliak.samsa.core.model.StaticMemberId
import java.time.Duration
import java.time.Instant

interface LeaseRepository {

    fun findByGroupAndMemberId(groupId: GroupId, memberId: StaticMemberId): Lease?

    fun findFreeByGroup(groupId: GroupId): Lease?

    fun findAllByGroup(groupId: GroupId): List<Lease>

    fun findAllExpired(now: Instant): List<Lease>

    fun save(lease: Lease): Lease

    /**
     * Atomically save only if no lease exists for the given group+member key.
     * Returns true if saved, false if a lease already exists.
     */
    fun saveIfAbsent(lease: Lease): Boolean

    /**
     * Atomically read-modify-write a lease for the given group+member key.
     * The [update] function receives the current lease and returns the new one.
     * Returns the updated lease, or null if no lease exists for the key.
     * Exceptions thrown by [update] propagate to the caller and the entry is not modified.
     */
    fun updateIfPresent(groupId: GroupId, memberId: StaticMemberId, update: (Lease) -> Lease): Lease?

    /**
     * Atomically claim the first free lease in a group by applying [update].
     * Scans for free leases and attempts CAS; if another thread claims it first, continues to next.
     * Returns the updated lease, or null if no free lease is available.
     */
    fun claimFirstFree(groupId: GroupId, update: (Lease) -> Lease): Lease?

    /**
     * Find all leases (FREE or LEASED) whose lastHeartbeat is older than now - removalThreshold.
     * Used by the background scanner to identify records for removal from the pool.
     */
    fun findAllForRemoval(now: Instant, removalThreshold: Duration): List<Lease>

    /**
     * Atomically remove a lease entry from the pool by its group+member key,
     * only if the current entry's lastHeartbeat matches [expectedLastHeartbeat]
     * (CAS-style check to avoid removing entries that received a recent heartbeat
     * between findAllForRemoval and removeIfStale).
     * Returns true if removed, false otherwise (not found, or heartbeat changed).
     */
    fun removeIfStale(
        groupId: GroupId,
        memberId: StaticMemberId,
        expectedLastHeartbeat: Instant
    ): Boolean
}
