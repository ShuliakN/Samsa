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
        log.info("Closing SamsaKafkaConsumer for group={}, memberId={}", groupId, staticMemberId)
        delegate.close()
        releaseLease()
    }

    override fun close(timeout: Duration) {
        log.info("Closing SamsaKafkaConsumer for group={}, memberId={}", groupId, staticMemberId)
        delegate.close(timeout)
        releaseLease()
    }

    private fun releaseLease() {
        try {
            samsaClient.release(lease.groupId)
        } catch (e: Exception) {
            log.warn("Failed to release Samsa lease for group={}: {}", groupId, e.message)
        }
        if (ownsSamsaClient) {
            try {
                samsaClient.close()
            } catch (e: Exception) {
                log.warn("Failed to close SamsaClient: {}", e.message)
            }
        }
    }
}
