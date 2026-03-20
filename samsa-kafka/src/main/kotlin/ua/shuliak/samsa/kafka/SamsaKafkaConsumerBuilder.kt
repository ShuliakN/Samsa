package ua.shuliak.samsa.kafka

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.Deserializer
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.SamsaClient
import ua.shuliak.samsa.client.SamsaClientBuilder
import java.time.Duration
import java.util.Properties

/**
 * Builder for creating [SamsaKafkaConsumer] instances.
 *
 * Acquires a static member ID from Samsa, configures `group.instance.id`,
 * and creates a Kafka consumer with the acquired ID.
 *
 * Usage:
 * ```java
 * SamsaKafkaConsumer<String, String> consumer = SamsaKafkaConsumerBuilder
 *     .<String, String>newBuilder()
 *     .samsaTarget("localhost:6565")
 *     .holderId("pod-1")
 *     .consumerProperties(props)
 *     .build();
 *
 * consumer.subscribe(List.of("my-topic"));
 * // poll loop ...
 * consumer.close(); // releases Samsa lease + closes Kafka consumer
 * ```
 *
 * @param K the key type
 * @param V the value type
 */
class SamsaKafkaConsumerBuilder<K, V> private constructor() {

    private val log = LoggerFactory.getLogger(SamsaKafkaConsumerBuilder::class.java)

    private var samsaClient: SamsaClient? = null
    private var samsaTarget: String? = null
    private var properties: Properties? = null
    private var keyDeserializer: Deserializer<K>? = null
    private var valueDeserializer: Deserializer<V>? = null
    private var holderId: String? = null
    private var preferredMemberId: String? = null
    private var acquireTimeout: Duration? = null

    /** Provide an existing [SamsaClient]. Mutually exclusive with [samsaTarget]. */
    fun samsaClient(client: SamsaClient): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.samsaClient = client }

    /** Set the Samsa server address to auto-create a client. Mutually exclusive with [samsaClient]. */
    fun samsaTarget(target: String): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.samsaTarget = target }

    /** Set the Kafka consumer properties. Must include `group.id`. */
    fun consumerProperties(properties: Properties): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.properties = Properties().apply { putAll(properties) } }

    /** Set the key deserializer (alternative to setting it in properties). */
    fun keyDeserializer(deserializer: Deserializer<K>): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.keyDeserializer = deserializer }

    /** Set the value deserializer (alternative to setting it in properties). */
    fun valueDeserializer(deserializer: Deserializer<V>): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.valueDeserializer = deserializer }

    /** Set the unique identifier for this client instance (e.g. pod name, hostname). */
    fun holderId(holderId: String): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.holderId = holderId }

    /** Set the preferred static member ID. If not set, one is generated from `{groupId}-{holderId}`. */
    fun preferredMemberId(memberId: String): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.preferredMemberId = memberId }

    /** Set the timeout for waiting for a free lease during acquire. If not set, acquire returns immediately. */
    fun acquireTimeout(timeout: Duration): SamsaKafkaConsumerBuilder<K, V> =
        apply { this.acquireTimeout = timeout }

    /**
     * Build the [SamsaKafkaConsumer].
     *
     * This acquires a static member ID from Samsa (or falls back to the preferred ID),
     * sets `group.instance.id` in the consumer properties, and creates the Kafka consumer.
     *
     * Kafka consumer creation is retried up to [KAFKA_CREATE_MAX_RETRIES] times while
     * holding the lease, to avoid releasing and re-acquiring the same lease in a livelock
     * when Kafka is temporarily unavailable.
     *
     * @throws IllegalArgumentException if required configuration is missing
     */
    fun build(): SamsaKafkaConsumer<K, V> {
        validate()

        val ownsSamsaClient = samsaClient == null
        val resolvedClient = samsaClient ?: SamsaClientBuilder.newBuilder()
            .target(samsaTarget!!)
            .apply { acquireTimeout?.let { acquireTimeout(it) } }
            .build()

        val props = properties!!
        val groupId = props.getProperty(ConsumerConfig.GROUP_ID_CONFIG)
        val resolvedHolderId = holderId!!
        val resolvedPreferredId = preferredMemberId
            ?: MemberIdGenerator.generate(groupId, resolvedHolderId)

        val lease = resolvedClient.acquireOrRegister(groupId, resolvedHolderId, resolvedPreferredId)
        log.info(
            "Acquired static member ID '{}' for group='{}' (connected={})",
            lease.staticMemberId, groupId, lease.connected
        )

        props[ConsumerConfig.GROUP_INSTANCE_ID_CONFIG] = lease.staticMemberId

        val consumer = try {
            createKafkaConsumerWithRetry(props, groupId)
        } catch (e: Exception) {
            log.error("Failed to create Kafka consumer after {} retries, releasing Samsa lease for group={}",
                KAFKA_CREATE_MAX_RETRIES, groupId, e)
            try {
                resolvedClient.release(groupId)
            } catch (releaseEx: Exception) {
                log.warn("Failed to release Samsa lease after consumer creation failure: {}", releaseEx.message)
            }
            if (ownsSamsaClient) {
                resolvedClient.close()
            }
            throw e
        }

        return SamsaKafkaConsumer(
            samsaClient = resolvedClient,
            lease = lease,
            delegate = consumer,
            ownsSamsaClient = ownsSamsaClient
        )
    }

    private fun validate() {
        require(samsaClient != null || samsaTarget != null) {
            "Either samsaClient or samsaTarget must be set"
        }
        require(samsaClient == null || samsaTarget == null) {
            "Cannot set both samsaClient and samsaTarget"
        }
        requireNotNull(properties) { "consumerProperties must be set" }
        require(properties!!.containsKey(ConsumerConfig.GROUP_ID_CONFIG)) {
            "consumerProperties must contain '${ConsumerConfig.GROUP_ID_CONFIG}'"
        }
        requireNotNull(holderId) { "holderId must be set" }
    }

    private fun createKafkaConsumerWithRetry(props: Properties, groupId: String): KafkaConsumer<K, V> {
        var lastException: Exception? = null
        for (attempt in 1..KAFKA_CREATE_MAX_RETRIES) {
            try {
                return createKafkaConsumer(props)
            } catch (e: Exception) {
                lastException = e
                if (attempt < KAFKA_CREATE_MAX_RETRIES) {
                    val delayMs = attempt * KAFKA_CREATE_RETRY_BASE_MS
                    log.warn("Kafka consumer creation failed (attempt {}/{}), retrying in {}ms while holding lease: group={}, error={}",
                        attempt, KAFKA_CREATE_MAX_RETRIES, delayMs, groupId, e.message)
                    Thread.sleep(delayMs)
                }
            }
        }
        throw lastException!!
    }

    private fun createKafkaConsumer(props: Properties): KafkaConsumer<K, V> =
        if (keyDeserializer != null && valueDeserializer != null) {
            KafkaConsumer(props, keyDeserializer, valueDeserializer)
        } else {
            KafkaConsumer(props)
        }

    companion object {
        private const val KAFKA_CREATE_MAX_RETRIES = 5
        private const val KAFKA_CREATE_RETRY_BASE_MS = 2000L

        @JvmStatic
        fun <K, V> newBuilder(): SamsaKafkaConsumerBuilder<K, V> = SamsaKafkaConsumerBuilder()
    }
}
