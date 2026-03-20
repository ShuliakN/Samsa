package ua.shuliak.samsa.client.heartbeat

import io.grpc.ManagedChannel
import io.grpc.StatusRuntimeException
import io.grpc.Status
import io.grpc.inprocess.InProcessChannelBuilder
import ua.shuliak.samsa.client.grpc.GrpcLeaseClient
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class HeartbeatSchedulerTest {

    private val heartbeatCalls = CopyOnWriteArrayList<LeaseKey>()
    private val failures = CopyOnWriteArrayList<Pair<LeaseKey, Exception>>()

    private val fakeChannel: ManagedChannel =
        InProcessChannelBuilder.forName("heartbeat-test-${System.nanoTime()}")
            .directExecutor()
            .build()

    private val fakeGrpcClient = object : GrpcLeaseClient(fakeChannel) {
        @Volatile var shouldFail = false

        override fun heartbeat(groupId: String, staticMemberId: String, holderId: String) {
            if (shouldFail) throw StatusRuntimeException(Status.UNAVAILABLE)
            heartbeatCalls.add(LeaseKey(groupId, staticMemberId, holderId))
        }

        override fun acquire(groupId: String, holderId: String, waitTimeout: Duration?) = null
        override fun register(groupId: String, staticMemberId: String, holderId: String) =
            throw UnsupportedOperationException()
        override fun release(groupId: String, staticMemberId: String, holderId: String) {}
    }

    private val scheduler = Executors.newSingleThreadScheduledExecutor { r ->
        Thread(r, "test-heartbeat").apply { isDaemon = true }
    }

    private val heartbeatScheduler = HeartbeatScheduler(
        grpcClient = fakeGrpcClient,
        scheduler = scheduler,
        interval = Duration.ofMillis(50),
        onHeartbeatFailed = { key, e -> failures.add(key to e) }
    )

    @Test
    fun `heartbeat is sent periodically`() {
        val key = LeaseKey("group-1", "member-1", "holder-1")

        heartbeatScheduler.startHeartbeat(key)
        Thread.sleep(200)
        heartbeatScheduler.stopHeartbeat("group-1")

        assertTrue(heartbeatCalls.size >= 2, "Expected at least 2 heartbeats, got ${heartbeatCalls.size}")
        heartbeatCalls.forEach { assertEquals(key, it) }
    }

    @Test
    fun `stopHeartbeat cancels task`() {
        val key = LeaseKey("group-1", "member-1", "holder-1")

        heartbeatScheduler.startHeartbeat(key)
        Thread.sleep(100)
        heartbeatScheduler.stopHeartbeat("group-1")
        val countAfterStop = heartbeatCalls.size
        Thread.sleep(150)

        assertEquals(countAfterStop, heartbeatCalls.size, "No new heartbeats should arrive after stop")
    }

    @Test
    fun `starting heartbeat for same group replaces previous`() {
        val key1 = LeaseKey("group-1", "member-1", "holder-1")
        val key2 = LeaseKey("group-1", "member-2", "holder-1")

        heartbeatScheduler.startHeartbeat(key1)
        Thread.sleep(80)
        heartbeatScheduler.startHeartbeat(key2)
        Thread.sleep(150)
        heartbeatScheduler.stopHeartbeat("group-1")

        val lastCalls = heartbeatCalls.takeLast(2)
        assertTrue(lastCalls.all { it == key2 }, "After replacement, only key2 should be heartbeated")
    }

    @Test
    fun `heartbeat failure invokes callback`() {
        val key = LeaseKey("group-1", "member-1", "holder-1")
        fakeGrpcClient.shouldFail = true

        heartbeatScheduler.startHeartbeat(key)
        Thread.sleep(150)
        heartbeatScheduler.stopHeartbeat("group-1")

        assertTrue(failures.isNotEmpty(), "Expected at least one failure callback")
        assertEquals(key, failures.first().first)
    }

    @Test
    fun `stopAll cancels all tasks`() {
        heartbeatScheduler.startHeartbeat(LeaseKey("group-1", "m1", "h1"))
        heartbeatScheduler.startHeartbeat(LeaseKey("group-2", "m2", "h1"))
        Thread.sleep(100)

        heartbeatScheduler.stopAll()
        val countAfterStop = heartbeatCalls.size
        Thread.sleep(150)

        assertEquals(countAfterStop, heartbeatCalls.size, "No heartbeats should arrive after stopAll")
    }
}
