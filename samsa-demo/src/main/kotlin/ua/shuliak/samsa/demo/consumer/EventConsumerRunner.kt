package ua.shuliak.samsa.demo.consumer

import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.common.TopicPartition
import org.slf4j.LoggerFactory
import org.springframework.boot.context.event.ApplicationReadyEvent
import org.springframework.context.SmartLifecycle
import org.springframework.context.event.EventListener
import java.time.Duration
import java.util.Properties
import java.util.concurrent.atomic.AtomicBoolean

/**
 * SmartLifecycle wrapper that runs a Kafka consume loop on a daemon thread.
 *
 * Delegates record processing to [RecordProcessor], partition buffering to
 * [PartitionBuffer], and consumer creation to [DemoConsumerFactory].
 */
class EventConsumerRunner(
    private val meterRegistry: MeterRegistry,
    private val bootstrapServers: String,
    private val topic: String,
    private val groupId: String,
    private val samsaTarget: String,
    private val samsaEnabled: Boolean,
    private val podName: String,
    private val processingDelayMs: Long,
    private val drainOnRevoke: Boolean
) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(EventConsumerRunner::class.java)
    private val running = AtomicBoolean(false)
    private var thread: Thread? = null
    @Volatile private var consumer: Consumer<String, String>? = null

    private val processor = RecordProcessor(processingDelayMs)
    private val buffer = PartitionBuffer(processor, podName)
    private val factory = DemoConsumerFactory(meterRegistry, samsaTarget, samsaEnabled, groupId, podName)

    override fun isAutoStartup(): Boolean = false

    @EventListener(ApplicationReadyEvent::class)
    fun onApplicationReady() {
        log.info("[DEMO] ApplicationReadyEvent received, starting consumer: pod={}", podName)
        start()
    }

    override fun start() {
        if (!running.compareAndSet(false, true)) return
        thread = Thread({ consume() }, "event-consumer").apply {
            isDaemon = true
            start()
        }
        log.info("[DEMO] EventConsumerRunner started: pod={}, samsa={}, drainOnRevoke={}, processingDelayMs={}",
            podName, samsaEnabled, drainOnRevoke, processingDelayMs)
    }

    override fun stop() {
        log.info("[DEMO] Stop requested for pod={}", podName)
        val stopStartMs = System.currentTimeMillis()
        running.set(false)
        consumer?.wakeup()
        thread?.join(10_000)
        val elapsed = System.currentTimeMillis() - stopStartMs
        log.info("[DEMO] EventConsumerRunner stopped, pod={}, elapsed={}ms", podName, elapsed)
    }

    override fun isRunning(): Boolean = running.get()

    private fun consume() {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
            put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
            put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor")
        }

        log.info("[DEMO] Creating consumer: pod={}, samsa={}", podName, samsaEnabled)
        val createStartMs = System.currentTimeMillis()
        val c = factory.createWithRetry(props, running) ?: return
        consumer = c

        val staticId = if (c is ua.shuliak.samsa.kafka.SamsaKafkaConsumer<*, *>) c.staticMemberId else "none"
        processor.initMetrics(meterRegistry, podName, staticId)
        buffer.initMetrics(meterRegistry, staticId)
        log.info("[DEMO] Consumer created: pod={}, samsa={}, staticMemberId={}, elapsed={}ms",
            podName, samsaEnabled, staticId, System.currentTimeMillis() - createStartMs)

        c.subscribe(listOf(topic), rebalanceListener(c))
        log.info("[DEMO] Consumer subscribed to topic={}, pod={}", topic, podName)

        try {
            pollLoop(c)
        } catch (_: org.apache.kafka.common.errors.WakeupException) {
            log.info("[DEMO] Consumer wakeup received (shutdown): pod={}", podName)
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
        } catch (e: Exception) {
            log.error("[DEMO] Consumer loop error: pod={}", podName, e)
        } finally {
            log.info("[DEMO] Closing consumer: pod={}", podName)
            val closeStartMs = System.currentTimeMillis()
            consumer = null
            c.close()
            log.info("[DEMO] Consumer closed: pod={}, elapsed={}ms", podName, System.currentTimeMillis() - closeStartMs)
        }
    }

    private fun pollLoop(c: Consumer<String, String>) {
        while (running.get()) {
            val records = c.poll(Duration.ofMillis(500))
            processor.updateLag(c)

            if (records.isEmpty) continue

            // Buffer records by partition so the revoke handler can access them
            for (record in records) {
                buffer.add(record)
            }

            // Process all buffered records
            for ((_, partitionRecords) in buffer.takeAll()) {
                for (record in partitionRecords) {
                    processor.process(record)
                }
            }

            c.commitAsync()
        }
    }

    private fun rebalanceListener(c: Consumer<String, String>) = object : ConsumerRebalanceListener {
        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            if (partitions.isEmpty()) return
            val startMs = System.currentTimeMillis()
            log.info("[REBALANCE] Partitions revoked: pod={}, partitions={}", podName, partitions)

            if (drainOnRevoke) {
                val offsets = buffer.drainAndCommit(partitions)
                if (offsets.isNotEmpty()) {
                    try {
                        c.commitSync(offsets, Duration.ofSeconds(30))
                        log.info("[REBALANCE] Drained and committed {} partitions: pod={}", offsets.size, podName)
                    } catch (e: Exception) {
                        log.warn("[REBALANCE] commitSync after drain failed: pod={}, error={}", podName, e.message)
                    }
                }
            } else {
                buffer.abandonAndCount(partitions)
            }

            // Commit whatever was already processed for remaining partitions
            try {
                c.commitSync(Duration.ofSeconds(30))
            } catch (e: Exception) {
                log.warn("[REBALANCE] commitSync failed during revocation: pod={}, error={}", podName, e.message)
            }

            log.info("[REBALANCE] Revocation complete: pod={}, partitions={}, elapsed={}ms",
                podName, partitions.size, System.currentTimeMillis() - startMs)
        }

        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
            log.info("[REBALANCE] Partitions assigned: pod={}, partitions={}", podName, partitions)
        }
    }
}
