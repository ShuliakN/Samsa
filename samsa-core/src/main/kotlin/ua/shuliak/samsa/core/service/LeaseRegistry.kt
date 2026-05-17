package ua.shuliak.samsa.core.service

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.Lease
import ua.shuliak.samsa.core.model.StaticMemberId
import java.time.Duration

interface LeaseRegistry {

    /**
     * Acquire a free static member ID for the given group.
     *
     * If a free ID exists, it is leased immediately.
     * If no free ID exists and [waitTimeout] is provided, waits in a FIFO queue.
     * Returns null if no free ID becomes available.
     *
     * The client should call [register] with a self-generated ID when this returns null.
     */
    fun acquire(groupId: GroupId, holderId: HolderId, waitTimeout: Duration? = null): Lease?

    /**
     * Register a new client-generated static member ID and lease it immediately.
     *
     * Used when [acquire] returns null (no free IDs) and the client
     * generates a new ID to add to the pool.
     */
    fun register(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId): Lease

    /**
     * Release a lease. Only the current holder can release.
     * The ID transitions to FREE and becomes available for the next waiter or acquire call.
     */
    fun release(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId)

    /**
     * Record a heartbeat for an active lease.
     * Updates the last heartbeat timestamp to extend the lease TTL.
     */
    fun heartbeat(groupId: GroupId, memberId: StaticMemberId, holderId: HolderId)

    /**
     * Expire all leases that have exceeded their TTL without heartbeat.
     * Returns the list of expired leases. Intended to be called periodically by a scheduler.
     */
    fun expireStaleLeases(): List<Lease>

    /**
     * Remove all stale entries from the pool whose lastHeartbeat is older than now - T_remove.
     * Unlike [expireStaleLeases], this completely removes the record (both FREE and LEASED states).
     * Returns the list of removed leases. Intended to be called periodically by a scheduler.
     */
    fun removeStaleEntries(): List<Lease>
}
