package ua.shuliak.samsa.server.config

import io.grpc.Server
import io.grpc.ServerBuilder
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import ua.shuliak.samsa.core.service.LeaseRegistry
import ua.shuliak.samsa.server.grpc.LeaseGrpcService
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit

@Component
class SamsaServerLifecycle(
    private val leaseGrpcService: LeaseGrpcService,
    private val leaseRegistry: LeaseRegistry,
    @Value("\${samsa.server.port:6565}") private val port: Int,
    @Value("\${samsa.server.expiration-check-interval:5s}") private val expirationCheckInterval: Duration
) {

    private val log = LoggerFactory.getLogger(SamsaServerLifecycle::class.java)

    private lateinit var grpcServer: Server
    private lateinit var expirationScheduler: ScheduledExecutorService
    private lateinit var expirationTask: ScheduledFuture<*>

    @PostConstruct
    fun start() {
        startGrpcServer()
        startExpirationScheduler()
        Thread.ofPlatform().name("grpc-await").daemon(false).start { grpcServer.awaitTermination() }
    }

    @PreDestroy
    fun stop() {
        log.info("Shutting down Samsa server...")
        expirationTask.cancel(false)
        expirationScheduler.shutdown()
        if (!expirationScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
            log.warn("Expiration scheduler did not terminate in time, forcing shutdown")
            expirationScheduler.shutdownNow()
        }
        grpcServer.shutdown()
        if (!grpcServer.awaitTermination(5, TimeUnit.SECONDS)) {
            log.warn("gRPC server did not terminate in time, forcing shutdown")
            grpcServer.shutdownNow()
        }
        log.info("Samsa server stopped")
    }

    private fun startGrpcServer() {
        grpcServer = ServerBuilder.forPort(port)
            .executor(Executors.newVirtualThreadPerTaskExecutor())
            .addService(leaseGrpcService)
            .build()
            .start()
        log.info("Samsa gRPC server started on port {}", port)
    }

    private fun startExpirationScheduler() {
        val threadFactory = Thread.ofVirtual().name("samsa-lease-expiry").factory()
        expirationScheduler = Executors.newSingleThreadScheduledExecutor(threadFactory)
        val periodMs = expirationCheckInterval.toMillis()
        expirationTask = expirationScheduler.scheduleWithFixedDelay(
            ::runExpiration,
            periodMs,
            periodMs,
            TimeUnit.MILLISECONDS
        )
        log.info("Lease expiration scheduler started (interval: {})", expirationCheckInterval)
    }

    private fun runExpiration() {
        try {
            leaseRegistry.removeStaleEntries()
        } catch (e: Exception) {
            log.error("Failed to remove stale lease entries", e)
        }
        try {
            leaseRegistry.expireStaleLeases()
        } catch (e: Exception) {
            // Swallow so scheduleWithFixedDelay keeps firing — a single failure must not halt expiry.
            log.error("Failed to expire stale leases", e)
        }
    }
}
