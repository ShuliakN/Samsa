package ua.shuliak.samsa.kafka

import io.grpc.ManagedChannel
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import ua.shuliak.samsa.client.SamsaClient
import ua.shuliak.samsa.client.SamsaClientBuilder
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.service.DefaultLeaseRegistry
import ua.shuliak.samsa.server.adapter.InMemoryLeaseRepository
import ua.shuliak.samsa.server.adapter.InMemoryWaitQueue
import ua.shuliak.samsa.server.grpc.LeaseGrpcService
import java.time.Duration
import java.time.Instant
import java.util.Properties
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Integration test for [SamsaKafkaConsumerBuilder] with an in-process gRPC server.
 *
 * Creates real [SamsaClient] and acquires leases. The resulting [KafkaConsumer]
 * is constructed with the acquired `group.instance.id` but is NOT connected
 * to a real Kafka broker — we verify the Samsa lifecycle integration only.
 */
class SamsaKafkaConsumerIntegrationTest {

    private lateinit var samsaClient: SamsaClient
    private lateinit var server: io.grpc.Server
    private lateinit var channel: ManagedChannel
    private lateinit var scheduler: ScheduledExecutorService

    private val fixedNow = Instant.parse("2025-01-15T10:00:00Z")

    @BeforeEach
    fun setUp() {
        val registry = DefaultLeaseRegistry(
            repository = InMemoryLeaseRepository(),
            waitQueue = InMemoryWaitQueue(),
            timeProvider = TimeProvider { fixedNow },
            defaultTtl = Duration.ofSeconds(30),
            removalThreshold = Duration.ofSeconds(60),
        )

        val serverName = InProcessServerBuilder.generateName()
        server = InProcessServerBuilder.forName(serverName)
            .directExecutor()
            .addService(LeaseGrpcService(registry))
            .build()
            .start()

        channel = InProcessChannelBuilder.forName(serverName)
            .directExecutor()
            .build()

        scheduler = Executors.newSingleThreadScheduledExecutor { r ->
            Thread(r, "test-heartbeat").apply { isDaemon = true }
        }

        samsaClient = SamsaClientBuilder.newBuilder()
            .channel(channel)
            .heartbeatInterval(Duration.ofSeconds(60))
            .scheduler(scheduler)
            .build()
    }

    @AfterEach
    fun tearDown() {
        samsaClient.close()
        channel.shutdownNow()
        server.shutdownNow()
        scheduler.shutdownNow()
    }

    @Test
    fun `builder acquires static member ID and sets group instance id`() {
        val consumer = buildConsumer("group-1", "pod-1", "member-1")

        assertEquals("member-1", consumer.staticMemberId)
        assertEquals("group-1", consumer.groupId)
        assertTrue(consumer.isLeaseConnected)

        // Verify the lease is tracked by the Samsa client
        val lease = samsaClient.getLease("group-1")
        assertNotNull(lease)
        assertEquals("member-1", lease.staticMemberId)

        consumer.close()
    }

    @Test
    fun `close releases the Samsa lease`() {
        val consumer = buildConsumer("group-1", "pod-1", "member-1")

        consumer.close()

        assertNull(samsaClient.getLease("group-1"))
    }

    @Test
    fun `acquire reuses freed ID`() {
        // Register and release to create a free ID
        val first = buildConsumer("group-1", "pod-1", "member-1")
        first.close()

        // New consumer should acquire the freed ID
        val second = buildConsumer("group-1", "pod-2", "member-new")

        assertEquals("member-1", second.staticMemberId, "Should reuse the freed member ID")

        second.close()
    }

    @Test
    fun `multiple groups managed independently`() {
        val consumer1 = buildConsumer("group-1", "pod-1", "member-a")
        val consumer2 = buildConsumer("group-2", "pod-1", "member-b")

        assertEquals("member-a", consumer1.staticMemberId)
        assertEquals("member-b", consumer2.staticMemberId)

        consumer1.close()

        // group-1 released, group-2 still active
        assertNull(samsaClient.getLease("group-1"))
        assertNotNull(samsaClient.getLease("group-2"))

        consumer2.close()
    }

    @Test
    fun `auto-generates preferred member ID when not set`() {
        val consumer = SamsaKafkaConsumerBuilder.newBuilder<String, String>()
            .samsaClient(samsaClient)
            .consumerProperties(consumerProps("group-1"))
            .holderId("pod-1")
            // No preferredMemberId — should auto-generate "group-1-pod-1"
            .keyDeserializer(StringDeserializer())
            .valueDeserializer(StringDeserializer())
            .build()

        assertEquals("group-1-pod-1", consumer.staticMemberId)

        consumer.close()
    }

    // --- Helpers ---

    private fun buildConsumer(
        groupId: String,
        holderId: String,
        preferredMemberId: String
    ): SamsaKafkaConsumer<String, String> =
        SamsaKafkaConsumerBuilder.newBuilder<String, String>()
            .samsaClient(samsaClient)
            .consumerProperties(consumerProps(groupId))
            .holderId(holderId)
            .preferredMemberId(preferredMemberId)
            .keyDeserializer(StringDeserializer())
            .valueDeserializer(StringDeserializer())
            .build()

    private fun consumerProps(groupId: String): Properties = Properties().apply {
        setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
        setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId)
        // Disable auto-connect to prevent broker connection attempts
        setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    }
}
