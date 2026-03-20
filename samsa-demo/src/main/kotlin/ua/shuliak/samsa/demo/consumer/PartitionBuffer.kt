package ua.shuliak.samsa.demo.consumer

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

/**
 * Buffers polled-but-not-yet-processed records by partition.
 *
 * During normal processing the buffer is filled after each poll() and drained
 * immediately. On partition revocation the buffer may still contain records
 * for the revoked partitions — [drainAndCommit] finishes processing them,
 * while [abandonAndCount] discards them (simulating the duplicate-delivery problem).
 */
class PartitionBuffer(
    private val processor: RecordProcessor,
    private val podName: String
) {
    private val log = LoggerFactory.getLogger(PartitionBuffer::class.java)

    private val pending = ConcurrentHashMap<TopicPartition, MutableList<ConsumerRecord<String, String>>>()

    private var abandonedCounter: Counter? = null
    private var drainedOnRevokeCounter: Counter? = null

    fun initMetrics(meterRegistry: MeterRegistry, staticMemberId: String) {
        abandonedCounter = Counter.builder("demo.messages.abandoned")
            .tag("pod", podName)
            .tag("static_member_id", staticMemberId)
            .register(meterRegistry)
        drainedOnRevokeCounter = Counter.builder("demo.messages.drained_on_revoke")
            .tag("pod", podName)
            .tag("static_member_id", staticMemberId)
            .register(meterRegistry)
    }

    /** Adds a polled record to the buffer for its partition. */
    fun add(record: ConsumerRecord<String, String>) {
        val tp = TopicPartition(record.topic(), record.partition())
        pending.computeIfAbsent(tp) { mutableListOf() }.add(record)
    }

    /** Removes and returns all buffered records, grouped by partition. */
    fun takeAll(): Map<TopicPartition, List<ConsumerRecord<String, String>>> {
        val snapshot = mutableMapOf<TopicPartition, List<ConsumerRecord<String, String>>>()
        for (tp in pending.keys.toList()) {
            val records = pending.remove(tp)
            if (records != null && records.isNotEmpty()) {
                snapshot[tp] = records
            }
        }
        return snapshot
    }

    /**
     * Strategy A — finishes processing all buffered records for the given partitions.
     * Returns the offset map suitable for commitSync.
     */
    fun drainAndCommit(partitions: Collection<TopicPartition>): Map<TopicPartition, OffsetAndMetadata> {
        val offsets = mutableMapOf<TopicPartition, OffsetAndMetadata>()
        for (tp in partitions) {
            val records = pending.remove(tp) ?: continue
            if (records.isEmpty()) continue
            log.info("[DRAIN] Processing {} buffered records for {}: pod={}", records.size, tp, podName)
            for (record in records) {
                processor.process(record)
                drainedOnRevokeCounter?.increment()
            }
            offsets[tp] = OffsetAndMetadata(records.last().offset() + 1)
        }
        return offsets
    }

    /**
     * Strategy B — abandons all buffered records for the given partitions.
     * These will be re-delivered to the new partition owner, risking duplicate side effects.
     * Returns the number of abandoned records.
     */
    fun abandonAndCount(partitions: Collection<TopicPartition>): Long {
        var count = 0L
        for (tp in partitions) {
            val records = pending.remove(tp)
            if (records != null && records.isNotEmpty()) {
                count += records.size
                log.warn("[REBALANCE] ABANDONED {} unprocessed records for {}: pod={} — " +
                    "these will be re-delivered to another consumer, risking duplicate side effects",
                    records.size, tp, podName)
            }
        }
        if (count > 0) {
            abandonedCounter?.increment(count.toDouble())
        }
        return count
    }
}
