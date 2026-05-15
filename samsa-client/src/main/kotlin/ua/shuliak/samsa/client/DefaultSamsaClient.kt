package ua.shuliak.samsa.client

import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusRuntimeException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.connection.ConnectionStateTracker
import ua.shuliak.samsa.client.event.SamsaClientEventListener
import ua.shuliak.samsa.client.grpc.GrpcLeaseClient
import ua.shuliak.samsa.client.heartbeat.HeartbeatScheduler
import ua.shuliak.samsa.client.heartbeat.LeaseKey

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
        log.info("[CLIENT] acquireOrRegister: group={}, holder={}, preferredMemberId={}", groupId, holderId, preferredMemberId)
        val startMs = System.currentTimeMillis()
        return try {
            val lease = tryAcquireThenRegister(groupId, holderId, preferredMemberId)
            val elapsed = System.currentTimeMillis() - startMs
            log.info("[CLIENT] acquireOrRegister succeeded: group={}, holder={}, memberId={}, connected=true, elapsed={}ms",
                groupId, holderId, lease.staticMemberId, elapsed)
            val key = LeaseKey(groupId, lease.staticMemberId, holderId)
            activeLeases[groupId] = ManagedLease(lease, key)
            heartbeatScheduler.startHeartbeat(key)
            safeNotify { listener?.onLeaseAcquired(lease) }
            lease
        } catch (e: Exception) {
            val elapsed = System.currentTimeMillis() - startMs
            log.warn(
                "[CLIENT] Samsa server unavailable for group={}, falling back to preferredMemberId={}, elapsed={}ms",
                groupId, preferredMemberId, elapsed, e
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
        log.info("[CLIENT] Releasing lease: group={}, memberId={}, holder={}", groupId, managed.lease.staticMemberId, managed.key.holderId)
        val startMs = System.currentTimeMillis()
        heartbeatScheduler.stopHeartbeat(groupId)
        if (managed.lease.connected) {
            tryRelease(managed)
        }
        val elapsed = System.currentTimeMillis() - startMs
        log.info("[CLIENT] Lease released: group={}, memberId={}, elapsed={}ms", groupId, managed.lease.staticMemberId, elapsed)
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
            reRegisterLease(groupId, managed)
        }
    }

    private fun reRegisterLease(groupId: String, managed: ManagedLease) {
        try {
            val lease = tryRegisterThenAcquire(groupId, managed.key.holderId, managed.key.staticMemberId)
            val key = LeaseKey(groupId, lease.staticMemberId, managed.key.holderId)
            activeLeases[groupId] = ManagedLease(lease, key)
            if (key != managed.key) {
                heartbeatScheduler.stopHeartbeat(groupId)
            }
            heartbeatScheduler.startHeartbeat(key)
            safeNotify { listener?.onLeaseAcquired(lease) }
            log.info("Re-registered lease for group={}", groupId)
        } catch (e: Exception) {
            log.warn("Failed to re-register lease for group={}: {}", groupId, e.message)
        }
    }

    private fun onHeartbeatFailed(key: LeaseKey, e: Exception) {
        if (e is StatusRuntimeException && e.status.code == Status.Code.NOT_FOUND) {
            val managed = activeLeases[key.groupId] ?: return
            log.info("Heartbeat NOT_FOUND for group={}, memberId={} — server forgot us, re-registering", key.groupId, key.staticMemberId)
            reRegisterLease(key.groupId, managed)
            return
        }
        log.debug("Heartbeat failure for group={} will be handled by connection tracker", key.groupId)
    }


    private fun tryAcquireThenRegister(
        groupId: String,
        holderId: String,
        preferredMemberId: String
    ): ClientLease =
        grpcClient.acquire(groupId, holderId, config.acquireTimeout)
            ?.also { log.info("[CLIENT] Acquired lease: group={}, memberId={}", groupId, it.staticMemberId) }
            ?: run {
                log.info("[CLIENT] Registering new lease: group={}, memberId={}, holder={}", groupId, preferredMemberId, holderId)
                grpcClient.register(groupId, preferredMemberId, holderId)
            }

    private fun tryRegisterThenAcquire(
        groupId: String,
        holderId: String,
        preferredMemberId: String
    ): ClientLease =
        try {
            grpcClient.register(groupId, preferredMemberId, holderId)
                .also { log.info("[CLIENT] Reclaimed prior identity: group={}, memberId={}", groupId, preferredMemberId) }
        } catch (e: StatusRuntimeException) {
            if (e.status.code != Status.Code.ALREADY_EXISTS) throw e
            log.info(
                "[CLIENT] Prior identity unavailable, acquiring different memberId: group={}, preferredMemberId={}",
                groupId, preferredMemberId
            )
            grpcClient.acquire(groupId, holderId, config.acquireTimeout)
                ?: error("No lease available for group=$groupId after register conflict")
        }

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
