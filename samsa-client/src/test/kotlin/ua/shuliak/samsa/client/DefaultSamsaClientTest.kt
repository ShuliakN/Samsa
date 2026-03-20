package ua.shuliak.samsa.client

import io.grpc.ManagedChannel
import io.grpc.Status
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import ua.shuliak.samsa.client.event.SamsaClientEventListener
import ua.shuliak.samsa.client.grpc.GrpcLeaseClient
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class DefaultSamsaClientTest {

    private lateinit var client: DefaultSamsaClient
    private lateinit var fakeGrpc: FakeGrpcLeaseClient
    private lateinit var scheduler: ScheduledExecutorService
    private lateinit var channel: ManagedChannel
    private lateinit var listener: RecordingEventListener

    @BeforeEach
    fun setUp() {
        channel = InProcessChannelBuilder
            .forName("default-client-test-${System.nanoTime()}")
            .directExecutor()
            .build()

        fakeGrpc = FakeGrpcLeaseClient(channel)
        scheduler = Executors.newSingleThreadScheduledExecutor { r ->
            Thread(r, "test-scheduler").apply { isDaemon = true }
        }
        listener = RecordingEventListener()

        client = DefaultSamsaClient(
            channel = channel,
            grpcClient = fakeGrpc,
            config = SamsaClientConfig(heartbeatInterval = Duration.ofSeconds(60)),
            listener = listener,
            scheduler = scheduler,
            ownsChannel = false,
            ownsScheduler = false
        )
    }

    @AfterEach
    fun tearDown() {
        try { client.close() } catch (_: Exception) {}
        channel.shutdownNow()
        scheduler.shutdownNow()
    }

    // --- acquireOrRegister ---

    @Test
    fun `acquireOrRegister returns server lease when acquire succeeds`() {
        fakeGrpc.acquireResult = ClientLease("member-1", "group-1", "holder-1", true)

        val lease = client.acquireOrRegister("group-1", "holder-1", "preferred-id")

        assertEquals("member-1", lease.staticMemberId)
        assertTrue(lease.connected)
    }

    @Test
    fun `acquireOrRegister falls through to register when acquire returns null`() {
        fakeGrpc.acquireResult = null
        fakeGrpc.registerResult = ClientLease("preferred-id", "group-1", "holder-1", true)

        val lease = client.acquireOrRegister("group-1", "holder-1", "preferred-id")

        assertEquals("preferred-id", lease.staticMemberId)
        assertTrue(lease.connected)
    }

    @Test
    fun `acquireOrRegister returns fallback when server unavailable`() {
        fakeGrpc.shouldThrow = StatusRuntimeException(Status.UNAVAILABLE)

        val lease = client.acquireOrRegister("group-1", "holder-1", "preferred-id")

        assertEquals("preferred-id", lease.staticMemberId)
        assertEquals("group-1", lease.groupId)
        assertEquals("holder-1", lease.holderId)
        assertFalse(lease.connected)
    }

    @Test
    fun `acquireOrRegister fires onLeaseAcquired for server lease`() {
        fakeGrpc.registerResult = ClientLease("member-1", "group-1", "holder-1", true)

        client.acquireOrRegister("group-1", "holder-1", "member-1")

        assertEquals(1, listener.acquiredLeases.size)
        assertEquals("member-1", listener.acquiredLeases.first().staticMemberId)
    }

    @Test
    fun `acquireOrRegister does not fire onLeaseAcquired for fallback`() {
        fakeGrpc.shouldThrow = StatusRuntimeException(Status.UNAVAILABLE)

        client.acquireOrRegister("group-1", "holder-1", "preferred-id")

        assertTrue(listener.acquiredLeases.isEmpty())
    }

    // --- getLease / getActiveLeases ---

    @Test
    fun `getLease returns active lease`() {
        fakeGrpc.registerResult = ClientLease("member-1", "group-1", "holder-1", true)
        client.acquireOrRegister("group-1", "holder-1", "member-1")

        val lease = client.getLease("group-1")

        assertNotNull(lease)
        assertEquals("member-1", lease.staticMemberId)
    }

    @Test
    fun `getLease returns null for unknown group`() {
        assertNull(client.getLease("unknown-group"))
    }

    @Test
    fun `getActiveLeases returns all managed leases`() {
        fakeGrpc.registerResult = ClientLease("m1", "group-1", "h1", true)
        client.acquireOrRegister("group-1", "h1", "m1")

        fakeGrpc.registerResult = ClientLease("m2", "group-2", "h1", true)
        client.acquireOrRegister("group-2", "h1", "m2")

        assertEquals(2, client.getActiveLeases().size)
    }

    // --- release ---

    @Test
    fun `release removes lease and fires event`() {
        fakeGrpc.registerResult = ClientLease("member-1", "group-1", "holder-1", true)
        client.acquireOrRegister("group-1", "holder-1", "member-1")

        client.release("group-1")

        assertNull(client.getLease("group-1"))
        assertEquals(1, listener.releasedGroups.size)
        assertEquals("group-1", listener.releasedGroups.first().first)
    }

    @Test
    fun `release calls gRPC release for connected lease`() {
        fakeGrpc.registerResult = ClientLease("member-1", "group-1", "holder-1", true)
        client.acquireOrRegister("group-1", "holder-1", "member-1")

        client.release("group-1")

        assertTrue(fakeGrpc.releaseCalls.isNotEmpty())
    }

    @Test
    fun `release skips gRPC call for disconnected lease`() {
        fakeGrpc.shouldThrow = StatusRuntimeException(Status.UNAVAILABLE)
        client.acquireOrRegister("group-1", "holder-1", "preferred-id")
        fakeGrpc.shouldThrow = null

        client.release("group-1")

        assertTrue(fakeGrpc.releaseCalls.isEmpty())
    }

    @Test
    fun `release is no-op for unknown group`() {
        client.release("unknown-group")

        assertTrue(listener.releasedGroups.isEmpty())
    }

    // --- close ---

    @Test
    fun `close releases all leases`() {
        fakeGrpc.registerResult = ClientLease("m1", "group-1", "h1", true)
        client.acquireOrRegister("group-1", "h1", "m1")

        fakeGrpc.registerResult = ClientLease("m2", "group-2", "h1", true)
        client.acquireOrRegister("group-2", "h1", "m2")

        client.close()

        assertTrue(client.getActiveLeases().isEmpty())
        assertEquals(2, listener.releasedGroups.size)
    }

    @Test
    fun `double close is idempotent`() {
        client.close()
        client.close() // should not throw
    }

    @Test
    fun `operations after close throw IllegalStateException`() {
        client.close()

        assertFailsWith<IllegalStateException> {
            client.acquireOrRegister("group-1", "holder-1", "member-1")
        }
        assertFailsWith<IllegalStateException> {
            client.release("group-1")
        }
    }

    // --- Test doubles ---

    private class FakeGrpcLeaseClient(channel: ManagedChannel) : GrpcLeaseClient(channel) {
        var acquireResult: ClientLease? = null
        var registerResult: ClientLease? = null
        var shouldThrow: Exception? = null
        val releaseCalls = CopyOnWriteArrayList<Triple<String, String, String>>()

        override fun acquire(groupId: String, holderId: String, waitTimeout: Duration?): ClientLease? {
            shouldThrow?.let { throw it }
            return acquireResult
        }

        override fun register(groupId: String, staticMemberId: String, holderId: String): ClientLease {
            shouldThrow?.let { throw it }
            return registerResult ?: throw IllegalStateException("registerResult not set")
        }

        override fun release(groupId: String, staticMemberId: String, holderId: String) {
            shouldThrow?.let { throw it }
            releaseCalls.add(Triple(groupId, staticMemberId, holderId))
        }

        override fun heartbeat(groupId: String, staticMemberId: String, holderId: String) {
            shouldThrow?.let { throw it }
        }
    }

    private class RecordingEventListener : SamsaClientEventListener {
        val acquiredLeases = CopyOnWriteArrayList<ClientLease>()
        val releasedGroups = CopyOnWriteArrayList<Pair<String, String>>()

        override fun onLeaseAcquired(lease: ClientLease) {
            acquiredLeases.add(lease)
        }

        override fun onLeaseReleased(groupId: String, staticMemberId: String) {
            releasedGroups.add(groupId to staticMemberId)
        }
    }
}
