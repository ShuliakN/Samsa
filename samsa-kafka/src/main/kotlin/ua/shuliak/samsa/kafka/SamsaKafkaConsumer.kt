package ua.shuliak.samsa.kafka

import org.apache.kafka.clients.consumer.Consumer
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.ClientLease
import ua.shuliak.samsa.client.SamsaClient
import java.time.Duration

/**
 * A Kafka [Consumer] that automatically manages a Samsa static member ID lease.
 *
 * All [Consumer] methods delegate to the inner Kafka consumer.
 * On [close], the Samsa lease is released before closing the Kafka consumer.
 *
 * Use [SamsaKafkaConsumerBuilder] to create instances.
 *
 * @param K the key type
 * @param V the value type
 */
class SamsaKafkaConsumer<K, V> internal constructor(
    private val samsaClient: SamsaClient,
    private val lease: ClientLease,
    private val delegate: Consumer<K, V>,
    private val ownsSamsaClient: Boolean
) : Consumer<K, V> by delegate {

    private val log = LoggerFactory.getLogger(SamsaKafkaConsumer::class.java)

    /** The static member ID acquired from Samsa (used as `group.instance.id`). */
    val staticMemberId: String get() = lease.staticMemberId

    /** The Kafka consumer group ID. */
    val groupId: String get() = lease.groupId

    /** Whether the lease is backed by the Samsa server (vs. local fallback). */
    val isLeaseConnected: Boolean get() = lease.connected

    override fun close() {
        val startMs = System.currentTimeMillis()
        log.info("[KAFKA] Closing SamsaKafkaConsumer: group={}, memberId={}", groupId, staticMemberId)

        // 1. Release samsa lease first — enables handoff to waiting new pod
        log.info("[KAFKA] Releasing samsa lease: group={}, memberId={}", groupId, staticMemberId)
        try {
            samsaClient.release(lease.groupId)
            log.info("[KAFKA] Samsa lease released: group={}, memberId={}, elapsed={}ms", groupId, staticMemberId, System.currentTimeMillis() - startMs)
        } catch (e: Exception) {
            log.warn("[KAFKA] Failed to release samsa lease: group={}, error={}", groupId, e.message)
        }

        // 2. Close Kafka consumer — new pod should have already joined with same static member ID
        log.info("[KAFKA] Closing Kafka delegate: group={}, memberId={}", groupId, staticMemberId)
        val kafkaCloseStartMs = System.currentTimeMillis()
        delegate.close()
        log.info("[KAFKA] Kafka delegate closed: group={}, memberId={}, elapsed={}ms", groupId, staticMemberId, System.currentTimeMillis() - kafkaCloseStartMs)

        // 3. Cleanup samsa client resources last (channel/scheduler shutdown) — non-critical
        if (ownsSamsaClient) {
            try {
                samsaClient.close()
            } catch (e: Exception) {
                log.warn("[KAFKA] Failed to close SamsaClient: {}", e.message)
            }
        }
        log.info("[KAFKA] SamsaKafkaConsumer closed: group={}, memberId={}, totalElapsed={}ms", groupId, staticMemberId, System.currentTimeMillis() - startMs)
    }

    override fun close(timeout: Duration) {
        val startMs = System.currentTimeMillis()
        log.info("[KAFKA] Closing SamsaKafkaConsumer (timeout={}): group={}, memberId={}", timeout, groupId, staticMemberId)

        try {
            samsaClient.release(lease.groupId)
            log.info("[KAFKA] Samsa lease released: group={}, memberId={}", groupId, staticMemberId)
        } catch (e: Exception) {
            log.warn("[KAFKA] Failed to release samsa lease: group={}, error={}", groupId, e.message)
        }

        delegate.close(timeout)

        if (ownsSamsaClient) {
            try {
                samsaClient.close()
            } catch (e: Exception) {
                log.warn("[KAFKA] Failed to close SamsaClient: {}", e.message)
            }
        }
        log.info("[KAFKA] SamsaKafkaConsumer closed: group={}, memberId={}, totalElapsed={}ms", groupId, staticMemberId, System.currentTimeMillis() - startMs)
    }
}
