package ua.shuliak.samsa.client.grpc

import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.service.DefaultLeaseRegistry
import ua.shuliak.samsa.server.adapter.InMemoryLeaseRepository
import ua.shuliak.samsa.server.adapter.InMemoryWaitQueue
import ua.shuliak.samsa.server.grpc.LeaseGrpcService
import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class GrpcLeaseClientTest {

    private lateinit var grpcClient: GrpcLeaseClient
    private lateinit var server: io.grpc.Server
    private lateinit var channel: io.grpc.ManagedChannel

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

        grpcClient = GrpcLeaseClient(channel)
    }

    @AfterEach
    fun tearDown() {
        channel.shutdownNow()
        server.shutdownNow()
    }

    // --- Acquire ---

    @Test
    fun `acquire returns null when no free IDs exist`() {
        val result = grpcClient.acquire("group-1", "holder-1")

        assertNull(result)
    }

    @Test
    fun `acquire returns lease when free ID exists`() {
        grpcClient.register("group-1", "member-1", "holder-1")
        grpcClient.release("group-1", "member-1", "holder-1")

        val result = grpcClient.acquire("group-1", "holder-2")

        assertNotNull(result)
        assertEquals("member-1", result.staticMemberId)
        assertEquals("holder-2", result.holderId)
        assertTrue(result.connected)
    }

    // --- Register ---

    @Test
    fun `register creates and returns leased entry`() {
        val result = grpcClient.register("group-1", "member-1", "holder-1")

        assertEquals("member-1", result.staticMemberId)
        assertEquals("group-1", result.groupId)
        assertEquals("holder-1", result.holderId)
        assertTrue(result.connected)
    }

    // --- Release ---

    @Test
    fun `release succeeds for correct holder`() {
        grpcClient.register("group-1", "member-1", "holder-1")

        grpcClient.release("group-1", "member-1", "holder-1")

        // Verify lease is now free
        val acquired = grpcClient.acquire("group-1", "holder-2")
        assertNotNull(acquired)
    }

    @Test
    fun `release throws NOT_FOUND for unknown lease`() {
        val exception = assertFailsWith<StatusRuntimeException> {
            grpcClient.release("group-1", "unknown", "holder-1")
        }
        assertEquals(io.grpc.Status.NOT_FOUND.code, exception.status.code)
    }

    @Test
    fun `release throws PERMISSION_DENIED for wrong holder`() {
        grpcClient.register("group-1", "member-1", "holder-1")

        val exception = assertFailsWith<StatusRuntimeException> {
            grpcClient.release("group-1", "member-1", "wrong-holder")
        }
        assertEquals(io.grpc.Status.PERMISSION_DENIED.code, exception.status.code)
    }

    // --- Heartbeat ---

    @Test
    fun `heartbeat succeeds for active lease`() {
        grpcClient.register("group-1", "member-1", "holder-1")

        grpcClient.heartbeat("group-1", "member-1", "holder-1")
        // No exception = success
    }

    @Test
    fun `heartbeat throws NOT_FOUND for unknown lease`() {
        val exception = assertFailsWith<StatusRuntimeException> {
            grpcClient.heartbeat("group-1", "unknown", "holder-1")
        }
        assertEquals(io.grpc.Status.NOT_FOUND.code, exception.status.code)
    }
}
