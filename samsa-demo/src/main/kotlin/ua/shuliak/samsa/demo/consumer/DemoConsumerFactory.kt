package ua.shuliak.samsa.demo.consumer

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.kafka.SamsaKafkaConsumerBuilder
import java.time.Duration
import java.util.Properties
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Creates Kafka consumers (plain or Samsa-managed) with retry logic.
 */
class DemoConsumerFactory(
    private val meterRegistry: MeterRegistry,
    private val samsaTarget: String,
    private val samsaEnabled: Boolean,
    private val groupId: String,
    private val podName: String
) {
    private val log = LoggerFactory.getLogger(DemoConsumerFactory::class.java)

    /**
     * Creates a consumer, retrying on failure with exponential backoff.
     * Returns null if [running] becomes false before a consumer is created.
     */
    fun createWithRetry(props: Properties, running: AtomicBoolean): Consumer<String, String>? {
        var attempt = 0
        while (running.get()) {
            try {
                return if (samsaEnabled) createSamsaConsumer(props) else createPlainConsumer(props)
            } catch (e: Exception) {
                attempt++
                val delay = (attempt * 2).coerceAtMost(30).toLong()
                log.warn("Failed to create consumer (attempt {}), retrying in {}s: {}", attempt, delay, e.message)
                try {
                    Thread.sleep(delay * 1000)
                } catch (_: InterruptedException) {
                    Thread.currentThread().interrupt()
                    return null
                }
            }
        }
        return null
    }

    private fun createSamsaConsumer(props: Properties): Consumer<String, String> {
        val preferredMemberId = "$groupId-$podName"
        val consumer = SamsaKafkaConsumerBuilder.newBuilder<String, String>()
            .samsaTarget(samsaTarget)
            .consumerProperties(props)
            .keyDeserializer(StringDeserializer())
            .valueDeserializer(StringDeserializer())
            .holderId(podName)
            .acquireTimeout(Duration.ofSeconds(60))
            .build()

        val leaseType = if (consumer.staticMemberId == preferredMemberId) "registered" else "acquired"
        Counter.builder("demo.lease.assignments")
            .tag("pod", podName)
            .tag("static_member_id", consumer.staticMemberId)
            .tag("lease_type", leaseType)
            .register(meterRegistry)
            .increment()
        log.info("[DEMO] Lease assignment: pod={}, staticMemberId={}, leaseType={}", podName, consumer.staticMemberId, leaseType)

        return consumer
    }

    private fun createPlainConsumer(props: Properties): Consumer<String, String> =
        KafkaConsumer(props, StringDeserializer(), StringDeserializer())
}
