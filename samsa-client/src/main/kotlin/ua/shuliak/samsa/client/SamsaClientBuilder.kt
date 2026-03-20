package ua.shuliak.samsa.client

import io.grpc.ManagedChannel
import io.grpc.ManagedChannelBuilder
import ua.shuliak.samsa.client.event.SamsaClientEventListener
import ua.shuliak.samsa.client.grpc.GrpcLeaseClient
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService

/**
 * Builder for constructing [SamsaClient] instances.
 *
 * Usage:
 * ```java
 * SamsaClient client = SamsaClientBuilder.newBuilder()
 *     .target("localhost:6565")
 *     .heartbeatInterval(Duration.ofSeconds(10))
 *     .eventListener(myListener)
 *     .build();
 * ```
 */
class SamsaClientBuilder private constructor() {

    private var target: String? = null
    private var channel: ManagedChannel? = null
    private var heartbeatInterval: Duration = Duration.ofSeconds(10)
    private var acquireTimeout: Duration? = null
    private var listener: SamsaClientEventListener? = null
    private var scheduler: ScheduledExecutorService? = null

    companion object {
        @JvmStatic
        fun newBuilder(): SamsaClientBuilder = SamsaClientBuilder()
    }

    /** Set the server address (e.g. "localhost:6565"). Mutually exclusive with [channel]. */
    fun target(target: String): SamsaClientBuilder = apply { this.target = target }

    /** Provide a pre-built [ManagedChannel]. Mutually exclusive with [target]. */
    fun channel(channel: ManagedChannel): SamsaClientBuilder = apply { this.channel = channel }

    /** Set the heartbeat interval. Default: 10 seconds. */
    fun heartbeatInterval(interval: Duration): SamsaClientBuilder = apply { this.heartbeatInterval = interval }

    /** Set the timeout for waiting for a free lease during acquire. If null, acquire returns immediately. */
    fun acquireTimeout(timeout: Duration): SamsaClientBuilder = apply { this.acquireTimeout = timeout }

    /** Register an event listener for lifecycle events. */
    fun eventListener(listener: SamsaClientEventListener): SamsaClientBuilder = apply { this.listener = listener }

    /** Provide a custom [ScheduledExecutorService] for heartbeats (useful for testing or shared pools). */
    fun scheduler(scheduler: ScheduledExecutorService): SamsaClientBuilder = apply { this.scheduler = scheduler }

    /**
     * Build and return a new [SamsaClient] instance.
     *
     * @throws IllegalArgumentException if configuration is invalid
     */
    fun build(): SamsaClient {
        require(target != null || channel != null) { "Either target or channel must be set" }
        require(target == null || channel == null) { "Cannot set both target and channel" }
        require(!heartbeatInterval.isNegative && !heartbeatInterval.isZero) {
            "Heartbeat interval must be positive"
        }

        val ownsChannel = channel == null
        val resolvedChannel = channel ?: ManagedChannelBuilder
            .forTarget(target!!)
            .usePlaintext()
            .build()

        val ownsScheduler = scheduler == null
        val resolvedScheduler = scheduler ?: Executors.newSingleThreadScheduledExecutor { r ->
            Thread(r, "samsa-client-heartbeat").apply { isDaemon = true }
        }

        return DefaultSamsaClient(
            channel = resolvedChannel,
            grpcClient = GrpcLeaseClient(resolvedChannel),
            config = SamsaClientConfig(heartbeatInterval, acquireTimeout),
            listener = listener,
            scheduler = resolvedScheduler,
            ownsChannel = ownsChannel,
            ownsScheduler = ownsScheduler
        )
    }
}
