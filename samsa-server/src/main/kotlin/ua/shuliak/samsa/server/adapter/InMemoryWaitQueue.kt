package ua.shuliak.samsa.server.adapter

import org.slf4j.LoggerFactory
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

    private val log = LoggerFactory.getLogger(InMemoryWaitQueue::class.java)

    private data class WaiterSlot(val holderId: HolderId, val future: CompletableFuture<Lease>)

    private val queues = ConcurrentHashMap<GroupId, ConcurrentLinkedQueue<WaiterSlot>>()

    override fun await(groupId: GroupId, holderId: HolderId, timeout: Duration): Lease? {
        val future = CompletableFuture<Lease>()
        val slot = WaiterSlot(holderId, future)
        queueFor(groupId).add(slot)
        val queueSize = queues[groupId]?.size ?: 0
        log.info("[WAIT] Waiter enqueued: group={}, holder={}, timeout={}, queueSize={}", groupId, holderId, timeout, queueSize)
        val startMs = System.currentTimeMillis()
        return try {
            val lease = future.get(timeout.toMillis(), TimeUnit.MILLISECONDS)
            val elapsed = System.currentTimeMillis() - startMs
            log.info("[WAIT] Waiter fulfilled: group={}, holder={}, memberId={}, waited={}ms", groupId, holderId, lease.staticMemberId, elapsed)
            lease
        } catch (_: TimeoutException) {
            val elapsed = System.currentTimeMillis() - startMs
            log.warn("[WAIT] Waiter timed out: group={}, holder={}, waited={}ms", groupId, holderId, elapsed)
            future.cancel(false)
            null
        } catch (_: CancellationException) {
            log.info("[WAIT] Waiter cancelled: group={}, holder={}", groupId, holderId)
            null
        } catch (e: Exception) {
            log.warn("[WAIT] Waiter failed: group={}, holder={}, error={}", groupId, holderId, e.message)
            null
        }
    }

    override fun tryHandOff(groupId: GroupId, acquireFor: (HolderId) -> Lease?): Boolean {
        val queue = queues[groupId] ?: return false
        while (true) {
            val slot = queue.poll() ?: return false
            if (slot.future.isCancelled || slot.future.isDone) {
                log.debug("[WAIT] Skipping stale waiter: group={}, holder={}", groupId, slot.holderId)
                continue
            }
            val lease = acquireFor(slot.holderId)
            if (lease != null) {
                if (slot.future.complete(lease)) {
                    log.info("[WAIT] Handoff completed: group={}, memberId={}, toHolder={}", groupId, lease.staticMemberId, slot.holderId)
                    return true
                }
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
