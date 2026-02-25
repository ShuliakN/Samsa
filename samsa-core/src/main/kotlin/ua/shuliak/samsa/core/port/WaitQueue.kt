package ua.shuliak.samsa.core.port

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.Lease
import java.time.Duration

interface WaitQueue {

    /**
     * Wait for a lease to be handed off to this holder.
     * Returns the already-acquired lease if one is delivered within the timeout, null otherwise.
     *
     * @throws InterruptedException if the wait is cancelled
     */
    fun await(groupId: GroupId, holderId: HolderId, timeout: Duration): Lease?

    /**
     * Attempt to hand off a lease to the first waiting holder in the group.
     * Peeks at the first waiter, calls [acquireFor] with their holderId to atomically
     * acquire a lease on their behalf. If non-null, delivers it to the waiter.
     *
     * @return true if a lease was successfully handed off to a waiter
     */
    fun tryHandOff(groupId: GroupId, acquireFor: (HolderId) -> Lease?): Boolean

    /**
     * Returns the number of waiters for the given group.
     */
    fun waitingCount(groupId: GroupId): Int
}
