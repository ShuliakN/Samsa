package ua.shuliak.samsa.server.adapter

import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.Lease
import ua.shuliak.samsa.core.port.WaitQueue
import java.time.Duration
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class InMemoryWaitQueue : WaitQueue {

    private data class WaiterSlot(val holderId: HolderId, val future: CompletableFuture<Lease>)

    private val queues = ConcurrentHashMap<GroupId, ConcurrentLinkedQueue<WaiterSlot>>()

    override fun await(groupId: GroupId, holderId: HolderId, timeout: Duration): Lease? {
        val future = CompletableFuture<Lease>()
        val slot = WaiterSlot(holderId, future)
        queueFor(groupId).add(slot)
        return try {
            future.get(timeout.toMillis(), TimeUnit.MILLISECONDS)
        } catch (_: TimeoutException) {
            future.cancel(false)
            null
        } catch (_: CancellationException) {
            null
        } catch (_: Exception) {
            null
        }
    }

    override fun tryHandOff(groupId: GroupId, acquireFor: (HolderId) -> Lease?): Boolean {
        val queue = queues[groupId] ?: return false
        while (true) {
            val slot = queue.poll() ?: return false
            if (slot.future.isCancelled || slot.future.isDone) continue
            val lease = acquireFor(slot.holderId)
            if (lease != null) {
                if (slot.future.complete(lease)) return true
                // cancelled between check and complete — retry next waiter
                continue
            }
            // acquireFor returned null — put slot back and give up
            queue.add(slot)
            return false
        }
    }

    override fun waitingCount(groupId: GroupId): Int =
        queues[groupId]?.size ?: 0

    private fun queueFor(groupId: GroupId): ConcurrentLinkedQueue<WaiterSlot> =
        queues.computeIfAbsent(groupId) { ConcurrentLinkedQueue() }
}
