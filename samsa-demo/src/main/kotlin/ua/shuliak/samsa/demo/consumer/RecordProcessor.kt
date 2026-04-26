package ua.shuliak.samsa.demo.consumer

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * Processes individual Kafka records with an optional simulated processing delay.
 *
 * Tracks processing metrics and the highest processed offset per partition.
 */
class RecordProcessor(
    private val processingDelayMs: Long
) {
    private var processedCounter: Counter? = null
    private var latencyTimer: Timer? = null
    private val lagMaxRecords = AtomicLong(0)

    /** Highest processed offset per partition — used for precise commits on revocation. */
    val processedOffsets = ConcurrentHashMap<TopicPartition, Long>()

    fun initMetrics(meterRegistry: MeterRegistry, podName: String, staticMemberId: String) {
        processedCounter = Counter.builder("demo.messages.processed")
            .tag("pod", podName)
            .tag("static_member_id", staticMemberId)
            .register(meterRegistry)
        latencyTimer = Timer.builder("demo.messages.latency")
            .tag("pod", podName)
            .tag("static_member_id", staticMemberId)
            .publishPercentiles(0.5, 0.95, 0.99)
            .register(meterRegistry)
        Gauge.builder("demo.consumer.lag.max") { lagMaxRecords.get().toDouble() }
            .tag("pod", podName)
            .tag("static_member_id", staticMemberId)
            .baseUnit("records")
            .register(meterRegistry)
    }

    fun process(record: ConsumerRecord<String, String>) {
        val eventTimestamp = record.value().toLongOrNull() ?: return

        if (processingDelayMs > 0) {
            Thread.sleep(processingDelayMs)
        }

        val latencyMs = System.currentTimeMillis() - eventTimestamp
        processedCounter?.increment()
        latencyTimer?.record(latencyMs, TimeUnit.MILLISECONDS)

        val tp = TopicPartition(record.topic(), record.partition())
        processedOffsets.merge(tp, record.offset()) { old, new -> maxOf(old, new) }
    }

    /** Updates the lag gauge from Kafka's internal fetch-manager metrics (no network call). */
    fun updateLag(consumer: Consumer<*, *>) {
        consumer.metrics().entries
            .firstOrNull { it.key.group() == "consumer-fetch-manager-metrics" && it.key.name() == "records-lag-max" }
            ?.let { (_, metric) ->
                val v = metric.metricValue() as? Double ?: return@let
                if (!v.isNaN() && v >= 0) lagMaxRecords.set(v.toLong())
            }
    }
}
