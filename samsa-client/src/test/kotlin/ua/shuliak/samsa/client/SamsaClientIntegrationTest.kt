package ua.shuliak.samsa.client

import io.grpc.ManagedChannel
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import ua.shuliak.samsa.client.event.SamsaClientEventListener
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.service.DefaultLeaseRegistry
import ua.shuliak.samsa.server.adapter.InMemoryLeaseRepository
import ua.shuliak.samsa.server.adapter.InMemoryWaitQueue
import ua.shuliak.samsa.server.grpc.LeaseGrpcService
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * End-to-end integration test using an in-process gRPC server.
 */
class SamsaClientIntegrationTest {

    private lateinit var client: SamsaClient
    private lateinit var server: io.grpc.Server
    private lateinit var channel: ManagedChannel
    private lateinit var scheduler: ScheduledExecutorService
    private lateinit var listener: RecordingEventListener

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
        listener = RecordingEventListener()

        client = SamsaClientBuilder.newBuilder()
            .channel(channel)
            .heartbeatInterval(Duration.ofSeconds(60))
            .eventListener(listener)
            .scheduler(scheduler)
            .build()
    }

    @AfterEach
    fun tearDown() {
        client.close()
        channel.shutdownNow()
        server.shutdownNow()
        scheduler.shutdownNow()
    }

    @Test
    fun `register creates new lease when no free IDs`() {
        val lease = client.acquireOrRegister("group-1", "holder-1", "member-1")

        assertEquals("member-1", lease.staticMemberId)
        assertEquals("group-1", lease.groupId)
        assertEquals("holder-1", lease.holderId)
        assertTrue(lease.connected)
    }

    @Test
    fun `acquire returns existing free lease`() {
        // Register and release to create a free ID
        client.acquireOrRegister("group-1", "holder-1", "member-1")
        client.release("group-1")

        // New holder should acquire the free ID
        val lease = client.acquireOrRegister("group-1", "holder-2", "new-member")

        assertEquals("member-1", lease.staticMemberId, "Should reuse the freed member ID")
        assertEquals("holder-2", lease.holderId)
        assertTrue(lease.connected)
    }

    @Test
    fun `release makes ID available for next acquire`() {
        client.acquireOrRegister("group-1", "holder-1", "member-1")
        client.release("group-1")

        assertNull(client.getLease("group-1"))

        val lease = client.acquireOrRegister("group-1", "holder-2", "new-member")
        assertEquals("member-1", lease.staticMemberId)
    }

    @Test
    fun `multiple groups managed independently`() {
        val lease1 = client.acquireOrRegister("group-1", "holder-1", "member-a")
        val lease2 = client.acquireOrRegister("group-2", "holder-1", "member-b")

        assertEquals("member-a", lease1.staticMemberId)
        assertEquals("member-b", lease2.staticMemberId)
        assertEquals(2, client.getActiveLeases().size)

        client.release("group-1")

        assertEquals(1, client.getActiveLeases().size)
        assertNull(client.getLease("group-1"))
        assertNotNull(client.getLease("group-2"))
    }

    @Test
    fun `close releases all leases`() {
        client.acquireOrRegister("group-1", "holder-1", "member-a")
        client.acquireOrRegister("group-2", "holder-1", "member-b")

        client.close()

        assertEquals(2, listener.releasedGroups.size)
    }

    @Test
    fun `event listener receives acquire and release events`() {
        client.acquireOrRegister("group-1", "holder-1", "member-1")

        assertEquals(1, listener.acquiredLeases.size)
        assertEquals("member-1", listener.acquiredLeases.first().staticMemberId)

        client.release("group-1")

        assertEquals(1, listener.releasedGroups.size)
        assertEquals("group-1", listener.releasedGroups.first().first)
    }

    @Test
    fun `getLease returns null after release`() {
        client.acquireOrRegister("group-1", "holder-1", "member-1")
        assertNotNull(client.getLease("group-1"))

        client.release("group-1")
        assertNull(client.getLease("group-1"))
    }

    @Test
    fun `acquire reuses freed ID over registering preferred`() {
        // Register two leases
        client.acquireOrRegister("group-1", "holder-1", "member-1")
        // Need a second client or direct gRPC call for this scenario
        // Release the first
        client.release("group-1")

        // Acquire — should get the freed "member-1" not register "preferred-new"
        val lease = client.acquireOrRegister("group-1", "holder-2", "preferred-new")
        assertEquals("member-1", lease.staticMemberId)
    }

    // --- Test doubles ---

    private class RecordingEventListener : SamsaClientEventListener {
        val acquiredLeases = CopyOnWriteArrayList<ClientLease>()
        val releasedGroups = CopyOnWriteArrayList<Pair<String, String>>()
        val connectionLost = CopyOnWriteArrayList<Unit>()
        val connectionRestored = CopyOnWriteArrayList<Unit>()

        override fun onLeaseAcquired(lease: ClientLease) {
            acquiredLeases.add(lease)
        }

        override fun onLeaseReleased(groupId: String, staticMemberId: String) {
            releasedGroups.add(groupId to staticMemberId)
        }

        override fun onConnectionLost() {
            connectionLost.add(Unit)
        }

        override fun onConnectionRestored() {
            connectionRestored.add(Unit)
        }
    }
}
