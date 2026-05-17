package ua.shuliak.samsa.server.grpc

import io.grpc.ManagedChannel
import io.grpc.Server
import io.grpc.StatusRuntimeException
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.inprocess.InProcessServerBuilder
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.service.DefaultLeaseRegistry
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.AcquireResponse
import ua.shuliak.samsa.proto.v1.HeartbeatRequest
import ua.shuliak.samsa.proto.v1.LeaseServiceGrpc
import ua.shuliak.samsa.proto.v1.LeaseStatus
import ua.shuliak.samsa.proto.v1.RegisterRequest
import ua.shuliak.samsa.proto.v1.ReleaseRequest
import ua.shuliak.samsa.server.adapter.InMemoryLeaseRepository
import ua.shuliak.samsa.server.adapter.InMemoryWaitQueue
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import com.google.protobuf.Duration as ProtoDuration

/**
 * End-to-end tests exercising full use-case scenarios from samsa-requirements.md
 * through the gRPC layer using blocking stubs.
 */
class SamsaGrpcE2eTest {

    private lateinit var stub: LeaseServiceGrpc.LeaseServiceBlockingStub
    private lateinit var channel: ManagedChannel
    private lateinit var server: Server
    private lateinit var time: ControllableTime
    private lateinit var registry: DefaultLeaseRegistry

    private val ttl = Duration.ofSeconds(30)
    private val removalThreshold = Duration.ofSeconds(60)

    @BeforeEach
    fun setUp() {
        time = ControllableTime(Instant.parse("2026-01-01T00:00:00Z"))
        val repository = InMemoryLeaseRepository()
        val waitQueue = InMemoryWaitQueue()
        registry = DefaultLeaseRegistry(
            repository = repository,
            waitQueue = waitQueue,
            timeProvider = time,
            defaultTtl = ttl,
            removalThreshold = removalThreshold,
        )

        val serverName = InProcessServerBuilder.generateName()
        server = InProcessServerBuilder.forName(serverName)
            .addService(LeaseGrpcService(registry))
            .build()
            .start()

        channel = InProcessChannelBuilder.forName(serverName)
            .build()

        stub = LeaseServiceGrpc.newBlockingStub(channel)
    }

    @AfterEach
    fun tearDown() {
        channel.shutdownNow()
        server.shutdownNow()
    }

    // ================================================================
    // 9.1 Rolling Deployment
    // ================================================================

    @Nested
    inner class RollingDeployment {

        @Test
        fun `old pod releases then new pod acquires same static member ID`() {
            stub.register(register("group-1", "member-1", "old-pod"))
            stub.release(release("group-1", "member-1", "old-pod"))

            val response = stub.acquire(acquire("group-1", "new-pod"))

            assertTrue(response.hasLease())
            assertEquals("member-1", response.lease.staticMemberId)
            assertEquals("new-pod", response.lease.holderId)
            assertEquals(LeaseStatus.LEASE_STATUS_LEASED, response.lease.status)
        }

        @Test
        fun `rolling deploy across 3 pods preserves all member IDs`() {
            val members = listOf("member-1", "member-2", "member-3")
            members.forEachIndexed { i, m ->
                stub.register(register("group-1", m, "old-pod-$i"))
            }

            members.forEachIndexed { i, m ->
                stub.release(release("group-1", m, "old-pod-$i"))
                val resp = stub.acquire(acquire("group-1", "new-pod-$i"))
                assertTrue(resp.hasLease())
                assertEquals(m, resp.lease.staticMemberId)
                assertEquals("new-pod-$i", resp.lease.holderId)
            }
        }

        @Test
        fun `new pod waits in queue while old pod is still running`() {
            stub.register(register("group-1", "member-1", "old-pod"))

            val executor = Executors.newSingleThreadExecutor()
            val ready = CountDownLatch(1)

            val future = executor.submit<AcquireResponse> {
                ready.countDown()
                stub.acquire(acquireWithWait("group-1", "new-pod", 5))
            }

            ready.await(1, TimeUnit.SECONDS)
            Thread.sleep(100)

            stub.release(release("group-1", "member-1", "old-pod"))

            val response = future.get(3, TimeUnit.SECONDS)
            assertTrue(response.hasLease())
            assertEquals("member-1", response.lease.staticMemberId)
            assertEquals("new-pod", response.lease.holderId)

            executor.shutdown()
        }
    }

    // ================================================================
    // 9.2 Canary Release
    // ================================================================

    @Nested
    inner class CanaryRelease {

        @Test
        fun `canary replaces existing instance and inherits its ID`() {
            stub.register(register("group-1", "member-1", "stable-pod"))
            stub.release(release("group-1", "member-1", "stable-pod"))

            val response = stub.acquire(acquire("group-1", "canary-pod"))

            assertTrue(response.hasLease())
            assertEquals("member-1", response.lease.staticMemberId)
            assertEquals("canary-pod", response.lease.holderId)
        }

        @Test
        fun `canary adding capacity gets no free ID then registers new`() {
            stub.register(register("group-1", "member-1", "stable-pod"))

            // No free IDs
            val acquireResp = stub.acquire(acquire("group-1", "canary-pod"))
            assertFalse(acquireResp.hasLease())

            // Canary registers a brand-new member ID
            val registerResp = stub.register(register("group-1", "member-2", "canary-pod"))
            assertEquals("member-2", registerResp.lease.staticMemberId)
            assertEquals("canary-pod", registerResp.lease.holderId)
        }
    }

    // ================================================================
    // 9.3 Horizontal Scaling
    // ================================================================

    @Nested
    inner class HorizontalScaling {

        @Test
        fun `scale up — new pod creates new ID when none free`() {
            stub.register(register("group-1", "member-1", "pod-1"))
            stub.register(register("group-1", "member-2", "pod-2"))

            val resp = stub.acquire(acquire("group-1", "pod-3"))
            assertFalse(resp.hasLease())

            val reg = stub.register(register("group-1", "member-3", "pod-3"))
            assertEquals("member-3", reg.lease.staticMemberId)
        }

        @Test
        fun `scale down then scale back up reuses freed IDs`() {
            stub.register(register("group-1", "member-1", "pod-1"))
            stub.register(register("group-1", "member-2", "pod-2"))
            stub.register(register("group-1", "member-3", "pod-3"))

            // Scale down
            stub.release(release("group-1", "member-3", "pod-3"))

            // Scale back up — reuses member-3
            val resp = stub.acquire(acquire("group-1", "pod-4"))
            assertTrue(resp.hasLease())
            assertEquals("member-3", resp.lease.staticMemberId)
            assertEquals("pod-4", resp.lease.holderId)
        }
    }

    // ================================================================
    // 9.4 Disaster Recovery
    // ================================================================

    @Nested
    inner class DisasterRecovery {

        @Test
        fun `all leases expire then new pods acquire freed IDs`() {
            stub.register(register("group-1", "member-1", "pod-1"))
            stub.register(register("group-1", "member-2", "pod-2"))

            // All pods crash — no heartbeats
            time.advance(ttl.plusSeconds(1))
            registry.expireStaleLeases()

            // New pods acquire
            val r1 = stub.acquire(acquire("group-1", "new-pod-1"))
            val r2 = stub.acquire(acquire("group-1", "new-pod-2"))

            assertTrue(r1.hasLease())
            assertTrue(r2.hasLease())

            val ids = setOf(r1.lease.staticMemberId, r2.lease.staticMemberId)
            assertEquals(setOf("member-1", "member-2"), ids)
        }

        @Test
        fun `partial failure — healthy pod survives, crashed pod expires`() {
            stub.register(register("group-1", "member-1", "pod-1"))
            stub.register(register("group-1", "member-2", "pod-2"))

            // pod-1 heartbeats, pod-2 does not
            time.advance(Duration.ofSeconds(15))
            stub.heartbeat(heartbeat("group-1", "member-1", "pod-1"))

            time.advance(Duration.ofSeconds(16))
            registry.expireStaleLeases()

            // member-2 is now free, member-1 is still leased
            val resp = stub.acquire(acquire("group-1", "new-pod"))
            assertTrue(resp.hasLease())
            assertEquals("member-2", resp.lease.staticMemberId)

            // No more free IDs
            val resp2 = stub.acquire(acquire("group-1", "another-pod"))
            assertFalse(resp2.hasLease())
        }
    }

    // ================================================================
    // 4.2.1 Acquire
    // ================================================================

    @Nested
    inner class AcquireFlow {

        @Test
        fun `acquire returns free ID immediately`() {
            stub.register(register("group-1", "member-1", "pod-1"))
            stub.release(release("group-1", "member-1", "pod-1"))

            val resp = stub.acquire(acquire("group-1", "pod-2"))
            assertTrue(resp.hasLease())
            assertEquals(LeaseStatus.LEASE_STATUS_LEASED, resp.lease.status)
        }

        @Test
        fun `acquire returns empty when no free IDs and no wait`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val resp = stub.acquire(acquire("group-1", "pod-2"))
            assertFalse(resp.hasLease())
        }

        @Test
        fun `acquire with wait times out when nothing freed`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val resp = stub.acquire(acquireWithWait("group-1", "pod-2", 0, 200_000_000))
            assertFalse(resp.hasLease())
        }

        @Test
        fun `acquire with wait succeeds when ID released during wait`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val executor = Executors.newSingleThreadExecutor()
            val ready = CountDownLatch(1)

            val future = executor.submit<AcquireResponse> {
                ready.countDown()
                stub.acquire(acquireWithWait("group-1", "pod-2", 5))
            }

            ready.await(1, TimeUnit.SECONDS)
            Thread.sleep(100)

            stub.release(release("group-1", "member-1", "pod-1"))

            val resp = future.get(3, TimeUnit.SECONDS)
            assertTrue(resp.hasLease())
            assertEquals("member-1", resp.lease.staticMemberId)
            assertEquals("pod-2", resp.lease.holderId)

            executor.shutdown()
        }

        @Test
        fun `acquire with excessive wait timeout returns INVALID_ARGUMENT`() {
            val ex = assertFailsWith<StatusRuntimeException> {
                stub.acquire(acquireWithWait("group-1", "pod-1", 60))
            }
            assertEquals(io.grpc.Status.INVALID_ARGUMENT.code, ex.status.code)
        }
    }

    // ================================================================
    // 4.2.2 Release
    // ================================================================

    @Nested
    inner class ReleaseFlow {

        @Test
        fun `release makes ID available for next acquire`() {
            stub.register(register("group-1", "member-1", "pod-1"))
            stub.release(release("group-1", "member-1", "pod-1"))

            val resp = stub.acquire(acquire("group-1", "pod-2"))
            assertTrue(resp.hasLease())
            assertEquals("member-1", resp.lease.staticMemberId)
        }

        @Test
        fun `release by wrong holder returns PERMISSION_DENIED`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val ex = assertFailsWith<StatusRuntimeException> {
                stub.release(release("group-1", "member-1", "wrong-pod"))
            }
            assertEquals(io.grpc.Status.PERMISSION_DENIED.code, ex.status.code)
        }

        @Test
        fun `release non-existent lease returns NOT_FOUND`() {
            val ex = assertFailsWith<StatusRuntimeException> {
                stub.release(release("group-1", "no-such-member", "pod-1"))
            }
            assertEquals(io.grpc.Status.NOT_FOUND.code, ex.status.code)
        }

        @Test
        fun `release hands off to FIFO waiter`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val executor = Executors.newFixedThreadPool(2)
            val latch1 = CountDownLatch(1)
            val latch2 = CountDownLatch(1)

            val f1 = executor.submit<AcquireResponse> {
                latch1.countDown()
                stub.acquire(acquireWithWait("group-1", "waiter-1", 5))
            }
            latch1.await(1, TimeUnit.SECONDS)
            Thread.sleep(50)

            val f2 = executor.submit<AcquireResponse> {
                latch2.countDown()
                stub.acquire(acquireWithWait("group-1", "waiter-2", 0, 500_000_000))
            }
            latch2.await(1, TimeUnit.SECONDS)
            Thread.sleep(50)

            stub.release(release("group-1", "member-1", "pod-1"))

            val r1 = f1.get(3, TimeUnit.SECONDS)
            assertTrue(r1.hasLease())
            assertEquals("waiter-1", r1.lease.holderId)

            val r2 = f2.get(3, TimeUnit.SECONDS)
            assertFalse(r2.hasLease())

            executor.shutdown()
        }
    }

    // ================================================================
    // 4.2.3 Heartbeat
    // ================================================================

    @Nested
    inner class HeartbeatFlow {

        @Test
        fun `heartbeat keeps lease alive past TTL`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            repeat(6) {
                time.advance(Duration.ofSeconds(10))
                stub.heartbeat(heartbeat("group-1", "member-1", "pod-1"))
            }

            val expired = registry.expireStaleLeases()
            assertTrue(expired.isEmpty())
        }

        @Test
        fun `missed heartbeat causes expiration`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            time.advance(ttl.plusSeconds(1))
            val expired = registry.expireStaleLeases()
            assertEquals(1, expired.size)

            val resp = stub.acquire(acquire("group-1", "pod-2"))
            assertTrue(resp.hasLease())
            assertEquals("member-1", resp.lease.staticMemberId)
        }

        @Test
        fun `heartbeat from wrong holder returns PERMISSION_DENIED`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val ex = assertFailsWith<StatusRuntimeException> {
                stub.heartbeat(heartbeat("group-1", "member-1", "wrong-pod"))
            }
            assertEquals(io.grpc.Status.PERMISSION_DENIED.code, ex.status.code)
        }

        @Test
        fun `heartbeat for unknown lease returns NOT_FOUND`() {
            val ex = assertFailsWith<StatusRuntimeException> {
                stub.heartbeat(heartbeat("group-1", "no-such", "pod-1"))
            }
            assertEquals(io.grpc.Status.NOT_FOUND.code, ex.status.code)
        }
    }

    // ================================================================
    // 4.3 ID Lifecycle
    // ================================================================

    @Nested
    inner class IdLifecycle {

        @Test
        fun `full cycle — register, release, acquire, release, acquire`() {
            // Register (LEASED)
            val reg = stub.register(register("group-1", "member-1", "pod-1"))
            assertEquals(LeaseStatus.LEASE_STATUS_LEASED, reg.lease.status)

            // Release (FREE)
            stub.release(release("group-1", "member-1", "pod-1"))

            // Acquire (LEASED by pod-2)
            val a1 = stub.acquire(acquire("group-1", "pod-2"))
            assertTrue(a1.hasLease())
            assertEquals("pod-2", a1.lease.holderId)

            // Release again
            stub.release(release("group-1", "member-1", "pod-2"))

            // Acquire (LEASED by pod-3)
            val a2 = stub.acquire(acquire("group-1", "pod-3"))
            assertTrue(a2.hasLease())
            assertEquals("pod-3", a2.lease.holderId)
        }

        @Test
        fun `expiry then reacquire`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            time.advance(ttl.plusSeconds(1))
            registry.expireStaleLeases()

            val resp = stub.acquire(acquire("group-1", "pod-2"))
            assertTrue(resp.hasLease())
            assertEquals("member-1", resp.lease.staticMemberId)
        }
    }

    // ================================================================
    // 4.4 Wait Queue
    // ================================================================

    @Nested
    inner class WaitQueue {

        @Test
        fun `expired lease hands off to waiter`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val executor = Executors.newSingleThreadExecutor()
            val ready = CountDownLatch(1)

            val future = executor.submit<AcquireResponse> {
                ready.countDown()
                stub.acquire(acquireWithWait("group-1", "waiter", 5))
            }

            ready.await(1, TimeUnit.SECONDS)
            Thread.sleep(100)

            time.advance(ttl.plusSeconds(1))
            registry.expireStaleLeases()

            val resp = future.get(3, TimeUnit.SECONDS)
            assertTrue(resp.hasLease())
            assertEquals("member-1", resp.lease.staticMemberId)
            assertEquals("waiter", resp.lease.holderId)

            executor.shutdown()
        }
    }

    // ================================================================
    // Multi-Group Isolation
    // ================================================================

    @Nested
    inner class MultiGroupIsolation {

        @Test
        fun `operations on one group do not affect another`() {
            stub.register(register("group-a", "member-1", "pod-1"))
            stub.register(register("group-b", "member-1", "pod-2"))

            stub.release(release("group-a", "member-1", "pod-1"))

            // group-a free, group-b still leased
            val respA = stub.acquire(acquire("group-a", "pod-3"))
            assertTrue(respA.hasLease())

            // group-b has no free IDs
            val respB = stub.acquire(acquire("group-b", "pod-3"))
            assertFalse(respB.hasLease())
        }

        @Test
        fun `free ID in group-a not visible to group-b acquire`() {
            stub.register(register("group-a", "member-1", "pod-1"))
            stub.release(release("group-a", "member-1", "pod-1"))

            val resp = stub.acquire(acquire("group-b", "pod-2"))
            assertFalse(resp.hasLease())
        }
    }

    // ================================================================
    // Register — duplicate & error cases
    // ================================================================

    @Nested
    inner class RegisterFlow {

        @Test
        fun `register creates leased entry with correct fields`() {
            val resp = stub.register(register("group-1", "member-1", "pod-1"))

            assertTrue(resp.hasLease())
            assertEquals("member-1", resp.lease.staticMemberId)
            assertEquals("group-1", resp.lease.groupId)
            assertEquals("pod-1", resp.lease.holderId)
            assertEquals(LeaseStatus.LEASE_STATUS_LEASED, resp.lease.status)
            assertTrue(resp.lease.hasTtl())
        }

        @Test
        fun `duplicate register returns ALREADY_EXISTS`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            val ex = assertFailsWith<StatusRuntimeException> {
                stub.register(register("group-1", "member-1", "pod-2"))
            }
            assertEquals(io.grpc.Status.ALREADY_EXISTS.code, ex.status.code)
        }

        @Test
        fun `same member ID in different groups is allowed`() {
            val r1 = stub.register(register("group-a", "member-1", "pod-1"))
            val r2 = stub.register(register("group-b", "member-1", "pod-2"))

            assertEquals("group-a", r1.lease.groupId)
            assertEquals("group-b", r2.lease.groupId)
        }
    }

    // ================================================================
    // Ghost-ID Prevention via T_remove
    // ================================================================

    @Nested
    inner class GhostIdPrevention {

        @Test
        fun `removed entry is not reused — new client gets new ID`() {
            stub.register(register("group-1", "member-1", "pod-1"))

            // Client heartbeats at t=10, then goes silent.
            time.advance(Duration.ofSeconds(10))
            stub.heartbeat(heartbeat("group-1", "member-1", "pod-1"))

            // t=41: past T_lease=30 — expire. Entry is FREE but lastHeartbeat preserved at t=10.
            time.advance(Duration.ofSeconds(31))
            registry.expireStaleLeases()

            // t=71: past T_remove=60 from heartbeat at t=10. Remove.
            time.advance(Duration.ofSeconds(30))
            val removed = registry.removeStaleEntries()
            assertEquals(1, removed.size)

            // Client B tries to acquire — nothing free, since member-1 was removed.
            val acquireResp = stub.acquire(acquire("group-1", "pod-2"))
            assertFalse(acquireResp.hasLease())

            // Client B registers a new preferred ID — gets member-2 (not member-1).
            val regResp = stub.register(register("group-1", "member-2", "pod-2"))
            assertEquals("member-2", regResp.lease.staticMemberId)

            // Pool now contains only member-2.
            val all = registry.acquire(GroupId("group-1"), HolderId("scanner")) // expect null — only LEASED present
            assertEquals(null, all)
        }
    }

    // ================================================================
    // Helpers
    // ================================================================

    private class ControllableTime(var instant: Instant) : TimeProvider {
        override fun now(): Instant = instant
        fun advance(d: Duration) {
            instant = instant.plus(d)
        }
    }

    private fun acquire(groupId: String, holderId: String): AcquireRequest =
        AcquireRequest.newBuilder()
            .setGroupId(groupId)
            .setHolderId(holderId)
            .build()

    private fun acquireWithWait(groupId: String, holderId: String, seconds: Long, nanos: Int = 0): AcquireRequest =
        AcquireRequest.newBuilder()
            .setGroupId(groupId)
            .setHolderId(holderId)
            .setWaitTimeout(ProtoDuration.newBuilder().setSeconds(seconds).setNanos(nanos).build())
            .build()

    private fun register(groupId: String, memberId: String, holderId: String): RegisterRequest =
        RegisterRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(memberId)
            .setHolderId(holderId)
            .build()

    private fun release(groupId: String, memberId: String, holderId: String): ReleaseRequest =
        ReleaseRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(memberId)
            .setHolderId(holderId)
            .build()

    private fun heartbeat(groupId: String, memberId: String, holderId: String): HeartbeatRequest =
        HeartbeatRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(memberId)
            .setHolderId(holderId)
            .build()
}
