package ua.shuliak.samsa.server.grpc

import com.google.protobuf.Duration as ProtoDuration
import io.grpc.ManagedChannel
import io.grpc.Server
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.service.DefaultLeaseRegistry
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.HeartbeatRequest
import ua.shuliak.samsa.proto.v1.LeaseServiceGrpc
import ua.shuliak.samsa.proto.v1.LeaseStatus
import ua.shuliak.samsa.proto.v1.RegisterRequest
import ua.shuliak.samsa.proto.v1.ReleaseRequest
import ua.shuliak.samsa.server.adapter.InMemoryLeaseRepository
import ua.shuliak.samsa.server.adapter.InMemoryWaitQueue
import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class LeaseGrpcServiceTest {

    private lateinit var stub: LeaseServiceGrpc.LeaseServiceBlockingStub
    private lateinit var channel: ManagedChannel
    private lateinit var server: Server
    private lateinit var registry: DefaultLeaseRegistry

    private val fixedNow = Instant.parse("2025-01-15T10:00:00Z")
    private val timeProvider = TimeProvider { fixedNow }

    @BeforeEach
    fun setUp() {
        val repository = InMemoryLeaseRepository()
        val waitQueue = InMemoryWaitQueue()
        registry = DefaultLeaseRegistry(
            repository = repository,
            waitQueue = waitQueue,
            timeProvider = timeProvider,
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

        stub = LeaseServiceGrpc.newBlockingStub(channel)
    }

    @AfterEach
    fun tearDown() {
        channel.shutdownNow()
        server.shutdownNow()
    }

    // --- Register ---

    @Test
    fun `register creates and returns a leased entry`() {
        val response = stub.register(registerRequest("group-1", "member-1", "holder-1"))

        assertTrue(response.hasLease())
        assertEquals("member-1", response.lease.staticMemberId)
        assertEquals("group-1", response.lease.groupId)
        assertEquals(LeaseStatus.LEASE_STATUS_LEASED, response.lease.status)
        assertEquals("holder-1", response.lease.holderId)
    }

    @Test
    fun `register returns ALREADY_EXISTS when lease already registered`() {
        stub.register(registerRequest("group-1", "member-1", "holder-1"))

        val exception = assertFailsWith<StatusRuntimeException> {
            stub.register(registerRequest("group-1", "member-1", "holder-2"))
        }

        assertEquals(io.grpc.Status.ALREADY_EXISTS.code, exception.status.code)
    }

    // --- Acquire ---

    @Test
    fun `acquire returns lease when a free ID exists`() {
        // Register then release to create a free lease
        stub.register(registerRequest("group-1", "member-1", "holder-1"))
        stub.release(releaseRequest("group-1", "member-1", "holder-1"))

        val response = stub.acquire(acquireRequest("group-1", "holder-2"))

        assertTrue(response.hasLease())
        assertEquals("member-1", response.lease.staticMemberId)
        assertEquals(LeaseStatus.LEASE_STATUS_LEASED, response.lease.status)
        assertEquals("holder-2", response.lease.holderId)
    }

    @Test
    fun `acquire returns empty response when no free ID exists`() {
        val response = stub.acquire(acquireRequest("group-1", "holder-1"))

        assertFalse(response.hasLease())
    }

    @Test
    fun `acquire returns empty response when all IDs are leased`() {
        stub.register(registerRequest("group-1", "member-1", "holder-1"))

        val response = stub.acquire(acquireRequest("group-1", "holder-2"))

        assertFalse(response.hasLease())
    }

    @Test
    fun `acquire with excessive waitTimeout returns INVALID_ARGUMENT`() {
        val request = AcquireRequest.newBuilder()
            .setGroupId("group-1")
            .setHolderId("holder-1")
            .setWaitTimeout(ProtoDuration.newBuilder().setSeconds(60).build())
            .build()

        val exception = assertFailsWith<StatusRuntimeException> {
            stub.acquire(request)
        }

        assertEquals(io.grpc.Status.INVALID_ARGUMENT.code, exception.status.code)
    }

    // --- Release ---

    @Test
    fun `release succeeds for correct holder`() {
        stub.register(registerRequest("group-1", "member-1", "holder-1"))

        // Should not throw
        stub.release(releaseRequest("group-1", "member-1", "holder-1"))

        // Verify the lease is now free by acquiring it
        val response = stub.acquire(acquireRequest("group-1", "holder-2"))
        assertTrue(response.hasLease())
    }

    @Test
    fun `release returns NOT_FOUND for unknown lease`() {
        val exception = assertFailsWith<StatusRuntimeException> {
            stub.release(releaseRequest("group-1", "unknown-member", "holder-1"))
        }

        assertEquals(io.grpc.Status.NOT_FOUND.code, exception.status.code)
    }

    @Test
    fun `release returns PERMISSION_DENIED for wrong holder`() {
        stub.register(registerRequest("group-1", "member-1", "holder-1"))

        val exception = assertFailsWith<StatusRuntimeException> {
            stub.release(releaseRequest("group-1", "member-1", "wrong-holder"))
        }

        assertEquals(io.grpc.Status.PERMISSION_DENIED.code, exception.status.code)
    }

    // --- Heartbeat ---

    @Test
    fun `heartbeat succeeds for active lease`() {
        stub.register(registerRequest("group-1", "member-1", "holder-1"))

        // Should not throw
        stub.heartbeat(heartbeatRequest("group-1", "member-1", "holder-1"))
    }

    @Test
    fun `heartbeat returns NOT_FOUND for unknown lease`() {
        val exception = assertFailsWith<StatusRuntimeException> {
            stub.heartbeat(heartbeatRequest("group-1", "unknown-member", "holder-1"))
        }

        assertEquals(io.grpc.Status.NOT_FOUND.code, exception.status.code)
    }

    @Test
    fun `heartbeat returns PERMISSION_DENIED for wrong holder`() {
        stub.register(registerRequest("group-1", "member-1", "holder-1"))

        val exception = assertFailsWith<StatusRuntimeException> {
            stub.heartbeat(heartbeatRequest("group-1", "member-1", "wrong-holder"))
        }

        assertEquals(io.grpc.Status.PERMISSION_DENIED.code, exception.status.code)
    }

    // --- Request builders ---

    private fun acquireRequest(groupId: String, holderId: String): AcquireRequest =
        AcquireRequest.newBuilder()
            .setGroupId(groupId)
            .setHolderId(holderId)
            .build()

    private fun registerRequest(groupId: String, memberId: String, holderId: String): RegisterRequest =
        RegisterRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(memberId)
            .setHolderId(holderId)
            .build()

    private fun releaseRequest(groupId: String, memberId: String, holderId: String): ReleaseRequest =
        ReleaseRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(memberId)
            .setHolderId(holderId)
            .build()

    private fun heartbeatRequest(groupId: String, memberId: String, holderId: String): HeartbeatRequest =
        HeartbeatRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(memberId)
            .setHolderId(holderId)
            .build()
}
