package ua.shuliak.samsa.client

import io.grpc.ManagedChannel
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.connection.ConnectionStateTracker
import ua.shuliak.samsa.client.event.SamsaClientEventListener
import ua.shuliak.samsa.client.grpc.GrpcLeaseClient
import ua.shuliak.samsa.client.heartbeat.HeartbeatScheduler
import ua.shuliak.samsa.client.heartbeat.LeaseKey
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Internal holder for a lease and its heartbeat key.
 */
internal data class ManagedLease(
    val lease: ClientLease,
    val key: LeaseKey
)

/**
 * Default [SamsaClient] implementation.
 *
 * Ties together gRPC calls, automatic heartbeats, connection tracking,
 * and graceful degradation when the server is unavailable.
 */
internal class DefaultSamsaClient(
    private val channel: ManagedChannel,
    private val grpcClient: GrpcLeaseClient,
    private val config: SamsaClientConfig,
    private val listener: SamsaClientEventListener?,
    private val scheduler: ScheduledExecutorService,
    private val ownsChannel: Boolean,
    private val ownsScheduler: Boolean
) : SamsaClient {

    private val log = LoggerFactory.getLogger(DefaultSamsaClient::class.java)
    private val closed = AtomicBoolean(false)
    private val activeLeases = ConcurrentHashMap<String, ManagedLease>()

    private val heartbeatScheduler = HeartbeatScheduler(
        grpcClient = grpcClient,
        scheduler = scheduler,
        interval = config.heartbeatInterval,
        onHeartbeatFailed = ::onHeartbeatFailed
    )

    private val connectionTracker = ConnectionStateTracker(
        channel = channel,
        listener = listener,
        onReconnected = ::onConnectionRestored
    )

    init {
        connectionTracker.start()
    }

    override fun acquireOrRegister(
        groupId: String,
        holderId: String,
        preferredMemberId: String
    ): ClientLease {
        checkNotClosed()
        return try {
            val lease = tryAcquireThenRegister(groupId, holderId, preferredMemberId)
            val key = LeaseKey(groupId, lease.staticMemberId, holderId)
            activeLeases[groupId] = ManagedLease(lease, key)
            heartbeatScheduler.startHeartbeat(key)
            safeNotify { listener?.onLeaseAcquired(lease) }
            lease
        } catch (e: Exception) {
            log.warn(
                "Samsa server unavailable for group={}, falling back to preferredMemberId={}",
                groupId, preferredMemberId, e
            )
            val fallback = ClientLease(
                staticMemberId = preferredMemberId,
                groupId = groupId,
                holderId = holderId,
                connected = false
            )
            val key = LeaseKey(groupId, preferredMemberId, holderId)
            activeLeases[groupId] = ManagedLease(fallback, key)
            fallback
        }
    }

    override fun release(groupId: String) {
        checkNotClosed()
        val managed = activeLeases.remove(groupId) ?: return
        heartbeatScheduler.stopHeartbeat(groupId)
        if (managed.lease.connected) {
            tryRelease(managed)
        }
        safeNotify { listener?.onLeaseReleased(groupId, managed.lease.staticMemberId) }
    }

    override fun getLease(groupId: String): ClientLease? =
        activeLeases[groupId]?.lease

    override fun getActiveLeases(): List<ClientLease> =
        activeLeases.values.map { it.lease }

    override fun isConnected(): Boolean =
        connectionTracker.isConnected()

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        log.info("Closing SamsaClient...")

        activeLeases.keys.toList().forEach { groupId ->
            val managed = activeLeases.remove(groupId) ?: return@forEach
            heartbeatScheduler.stopHeartbeat(groupId)
            if (managed.lease.connected) {
                tryRelease(managed)
            }
            safeNotify { listener?.onLeaseReleased(groupId, managed.lease.staticMemberId) }
        }

        heartbeatScheduler.stopAll()
        shutdownResources()
        log.info("SamsaClient closed")
    }

    // --- Connection recovery ---

    private fun onConnectionRestored() {
        log.info("Re-registering fallback leases after connection recovery...")
        activeLeases.forEach { (groupId, managed) ->
            if (!managed.lease.connected) {
                reRegisterLease(groupId, managed)
            }
        }
    }

    private fun reRegisterLease(groupId: String, managed: ManagedLease) {
        try {
            val lease = grpcClient.register(groupId, managed.key.staticMemberId, managed.key.holderId)
            activeLeases[groupId] = ManagedLease(lease, managed.key)
            heartbeatScheduler.startHeartbeat(managed.key)
            safeNotify { listener?.onLeaseAcquired(lease) }
            log.info("Re-registered lease for group={}", groupId)
        } catch (e: Exception) {
            log.warn("Failed to re-register lease for group={}: {}", groupId, e.message)
        }
    }

    @Suppress("UNUSED_PARAMETER")
    private fun onHeartbeatFailed(key: LeaseKey, e: Exception) {
        // Connection tracker handles state transitions.
        // Lease stays active — graceful degradation.
        log.debug("Heartbeat failure for group={} will be handled by connection tracker", key.groupId)
    }

    // --- Helpers ---

    private fun tryAcquireThenRegister(
        groupId: String,
        holderId: String,
        preferredMemberId: String
    ): ClientLease =
        grpcClient.acquire(groupId, holderId)
            ?: grpcClient.register(groupId, preferredMemberId, holderId)

    private fun tryRelease(managed: ManagedLease) {
        try {
            grpcClient.release(managed.key.groupId, managed.key.staticMemberId, managed.key.holderId)
        } catch (e: Exception) {
            log.warn("Failed to release lease for group={}: {}", managed.key.groupId, e.message)
        }
    }

    private fun checkNotClosed() {
        check(!closed.get()) { "SamsaClient has been closed" }
    }

    private fun shutdownResources() {
        if (ownsScheduler) {
            scheduler.shutdown()
            scheduler.awaitTermination(5, TimeUnit.SECONDS)
        }
        if (ownsChannel) {
            channel.shutdown()
            channel.awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    private fun safeNotify(block: () -> Unit) {
        try {
            block()
        } catch (e: Exception) {
            log.error("Error in event listener callback", e)
        }
    }
}
