package ua.shuliak.samsa.client.heartbeat

import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.grpc.GrpcLeaseClient
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit

/**
 * Identity of a lease for heartbeat purposes.
 */
internal data class LeaseKey(
    val groupId: String,
    val staticMemberId: String,
    val holderId: String
)

/**
 * Manages periodic heartbeats for all active leases.
 *
 * Each group has at most one scheduled heartbeat task.
 * On heartbeat failure the [onHeartbeatFailed] callback is invoked
 * but the task is **not** cancelled — graceful degradation.
 */
internal class HeartbeatScheduler(
    private val grpcClient: GrpcLeaseClient,
    private val scheduler: ScheduledExecutorService,
    private val interval: Duration,
    private val onHeartbeatFailed: (LeaseKey, Exception) -> Unit
) {

    private val log = LoggerFactory.getLogger(HeartbeatScheduler::class.java)
    private val activeTasks = ConcurrentHashMap<String, ScheduledFuture<*>>()

    fun startHeartbeat(key: LeaseKey) {
        stopHeartbeat(key.groupId)
        val future = scheduler.scheduleAtFixedRate(
            { sendHeartbeat(key) },
            interval.toMillis(),
            interval.toMillis(),
            TimeUnit.MILLISECONDS
        )
        activeTasks[key.groupId] = future
        log.debug("Started heartbeat for group={}, memberId={}", key.groupId, key.staticMemberId)
    }

    fun stopHeartbeat(groupId: String) {
        activeTasks.remove(groupId)?.cancel(false)
    }

    fun stopAll() {
        activeTasks.values.forEach { it.cancel(false) }
        activeTasks.clear()
    }

    private fun sendHeartbeat(key: LeaseKey) {
        try {
            grpcClient.heartbeat(key.groupId, key.staticMemberId, key.holderId)
            log.trace("Heartbeat sent for group={}", key.groupId)
        } catch (e: Exception) {
            log.warn("Heartbeat failed for group={}: {}", key.groupId, e.message)
            onHeartbeatFailed(key, e)
        }
    }
}
