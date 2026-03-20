package ua.shuliak.samsa.server.config

import io.grpc.Server
import io.grpc.ServerBuilder
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component

import reactor.core.Disposable
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import ua.shuliak.samsa.core.service.LeaseRegistry
import ua.shuliak.samsa.server.grpc.LeaseGrpcService
import java.time.Duration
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
    private lateinit var expirationDisposable: Disposable
    private lateinit var expirationScheduler: Scheduler

    @PostConstruct
    fun start() {
        startGrpcServer()
        startExpirationScheduler()
        Thread({ grpcServer.awaitTermination() }, "grpc-await").start()
    }

    @PreDestroy
    fun stop() {
        log.info("Shutting down Samsa server...")
        expirationDisposable.dispose()
        expirationScheduler.dispose()
        grpcServer.shutdown()
        if (!grpcServer.awaitTermination(5, TimeUnit.SECONDS)) {
            log.warn("gRPC server did not terminate in time, forcing shutdown")
            grpcServer.shutdownNow()
        }
        log.info("Samsa server stopped")
    }

    private fun startGrpcServer() {
        grpcServer = ServerBuilder.forPort(port)
            .addService(leaseGrpcService)
            .build()
            .start()
        log.info("Samsa gRPC server started on port {}", port)
    }

    private fun startExpirationScheduler() {
        expirationScheduler = Schedulers.newSingle("samsa-lease-expiry", true)
        expirationDisposable = Flux.interval(expirationCheckInterval, expirationScheduler)
            .onBackpressureDrop()
            .concatMap {
                Mono.fromRunnable<Unit> { leaseRegistry.expireStaleLeases() }
                    .doOnError { e -> log.error("Failed to expire stale leases", e) }
                    .onErrorResume { Mono.empty() }
            }
            .subscribe()
        log.info("Lease expiration scheduler started (interval: {})", expirationCheckInterval)
    }
}
