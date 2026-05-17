package ua.shuliak.samsa.server.config

import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ua.shuliak.samsa.core.port.LeaseRepository
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.port.WaitQueue
import ua.shuliak.samsa.core.service.DefaultLeaseRegistry
import ua.shuliak.samsa.core.service.LeaseRegistry
import ua.shuliak.samsa.server.adapter.InMemoryLeaseRepository
import ua.shuliak.samsa.server.adapter.InMemoryWaitQueue
import ua.shuliak.samsa.server.adapter.SystemTimeProvider
import ua.shuliak.samsa.server.grpc.LeaseGrpcService
import java.time.Duration

@Configuration
class SamsaServerConfig(
    @Value("\${samsa.server.default-ttl:30s}") private val defaultTtl: Duration,
    @Value("\${samsa.server.removal-threshold:60s}") private val removalThreshold: Duration,
) {

    init {
        check(removalThreshold > defaultTtl) {
            "removal-threshold ($removalThreshold) must be greater than default-ttl ($defaultTtl)"
        }
    }

    @Bean
    fun timeProvider(): TimeProvider = SystemTimeProvider()

    @Bean
    fun leaseRepository(): LeaseRepository = InMemoryLeaseRepository()

    @Bean
    fun waitQueue(): WaitQueue = InMemoryWaitQueue()

    @Bean
    fun leaseRegistry(
        repository: LeaseRepository,
        waitQueue: WaitQueue,
        timeProvider: TimeProvider
    ): LeaseRegistry = DefaultLeaseRegistry(
        repository = repository,
        waitQueue = waitQueue,
        timeProvider = timeProvider,
        defaultTtl = defaultTtl,
        removalThreshold = removalThreshold,
    )

    @Bean
    fun leaseGrpcService(registry: LeaseRegistry): LeaseGrpcService =
        LeaseGrpcService(registry)
}
