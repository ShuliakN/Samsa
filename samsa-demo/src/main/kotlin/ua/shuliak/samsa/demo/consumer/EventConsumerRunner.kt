package ua.shuliak.samsa.demo.consumer

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import ua.shuliak.samsa.kafka.SamsaKafkaConsumerBuilder
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class EventConsumerRunner(
    private val meterRegistry: MeterRegistry,
    private val bootstrapServers: String,
    private val topic: String,
    private val groupId: String,
    private val samsaTarget: String,
    private val podName: String
) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(EventConsumerRunner::class.java)
    private val running = AtomicBoolean(false)
    private var thread: Thread? = null

    private val processedCounter: Counter by lazy {
        Counter.builder("demo.messages.processed")
            .tag("pod", podName)
            .register(meterRegistry)
    }

    private val latencyTimer: Timer by lazy {
        Timer.builder("demo.messages.latency")
            .tag("pod", podName)
            .publishPercentiles(0.5, 0.95, 0.99)
            .register(meterRegistry)
    }

    override fun start() {
        if (!running.compareAndSet(false, true)) return
        thread = Thread({ consume() }, "event-consumer").apply {
            isDaemon = true
            start()
        }
        log.info("EventConsumerRunner started for pod={}", podName)
    }

    override fun stop() {
        running.set(false)
        thread?.interrupt()
        log.info("EventConsumerRunner stopped")
    }

    override fun isRunning(): Boolean = running.get()

    private fun consume() {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
        }

        val consumer = SamsaKafkaConsumerBuilder.newBuilder<String, String>()
            .samsaTarget(samsaTarget)
            .consumerProperties(props)
            .keyDeserializer(StringDeserializer())
            .valueDeserializer(StringDeserializer())
            .holderId(podName)
            .build()

        log.info("Kafka consumer created with static member ID: {}", consumer.staticMemberId)
        consumer.subscribe(listOf(topic))

        try {
            while (running.get()) {
                val records = consumer.poll(Duration.ofMillis(500))
                for (record in records) {
                    val eventTimestamp = record.value().toLongOrNull() ?: continue
                    val latencyMs = System.currentTimeMillis() - eventTimestamp
                    processedCounter.increment()
                    latencyTimer.record(latencyMs, TimeUnit.MILLISECONDS)
                }
            }
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        } catch (e: Exception) {
            log.error("Consumer loop error", e)
        } finally {
            consumer.close()
        }
    }
}
