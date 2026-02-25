package ua.shuliak.samsa.core.service

import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import ua.shuliak.samsa.core.event.LeaseAcquired
import ua.shuliak.samsa.core.event.LeaseEvent
import ua.shuliak.samsa.core.event.LeaseEventListener
import ua.shuliak.samsa.core.event.LeaseExpired
import ua.shuliak.samsa.core.event.LeaseReleased
import ua.shuliak.samsa.core.exception.LeaseAlreadyExistsException
import ua.shuliak.samsa.core.exception.LeaseNotFoundException
import ua.shuliak.samsa.core.exception.UnauthorizedReleaseException
import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.Lease
import ua.shuliak.samsa.core.model.LeaseStatus
import ua.shuliak.samsa.core.model.StaticMemberId
import ua.shuliak.samsa.core.port.LeaseRepository
import ua.shuliak.samsa.core.port.TimeProvider
import ua.shuliak.samsa.core.port.WaitQueue
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

// --- Test doubles ---

class FixedTimeProvider(var instant: Instant) : TimeProvider {
    override fun now(): Instant = instant
    fun advance(duration: Duration) { instant = instant.plus(duration) }
}

class InMemoryLeaseRepository : LeaseRepository {

    private val store = ConcurrentHashMap<Pair<GroupId, StaticMemberId>, Lease>()

    override fun findByGroupAndMemberId(groupId: GroupId, memberId: StaticMemberId): Lease? =
        store[groupId to memberId]

    override fun findFreeByGroup(groupId: GroupId): Lease? =
        store.values.firstOrNull { it.groupId == groupId && it.isFree() }

    override fun findAllByGroup(groupId: GroupId): List<Lease> =
        store.values.filter { it.groupId == groupId }

    override fun findAllExpired(now: Instant): List<Lease> =
        store.values.filter { it.isExpired(now) }

    override fun save(lease: Lease): Lease {
        store[lease.groupId to lease.staticMemberId] = lease
        return lease
    }

    override fun saveIfAbsent(lease: Lease): Boolean =
        store.putIfAbsent(lease.groupId to lease.staticMemberId, lease) == null

    override fun updateIfPresent(groupId: GroupId, memberId: StaticMemberId, update: (Lease) -> Lease): Lease? {
        var result: Lease? = null
        store.computeIfPresent(groupId to memberId) { _, current ->
            update(current).also { result = it }
        }
        return result
    }

    override fun claimFirstFree(groupId: GroupId, update: (Lease) -> Lease): Lease? {
        for (entry in store) {
            val lease = entry.value
            if (lease.groupId != groupId || !lease.isFree()) continue

            var claimed: Lease? = null
            store.compute(entry.key) { _, current ->
                if (current != null && current.isFree()) {
                    update(current).also { claimed = it }
                } else {
                    current
                }
            }
            if (claimed != null) return claimed
        }
        return null
    }
}

class InMemoryWaitQueue : WaitQueue {

    override fun await(groupId: GroupId, holderId: HolderId, timeout: Duration): Lease? =
        null // synchronous tests — no concurrent releasers, always times out

    override fun tryHandOff(groupId: GroupId, acquireFor: (HolderId) -> Lease?): Boolean =
        false // no waiters in synchronous tests

    override fun waitingCount(groupId: GroupId): Int = 0
}

class RecordingEventListener : LeaseEventListener {
    val events = mutableListOf<LeaseEvent>()
    override fun onEvent(event: LeaseEvent) { events.add(event) }
}

// --- Tests ---

class DefaultLeaseRegistryTest {

    private val groupId = GroupId("test-group")
    private val holderId = HolderId("pod-1")
    private val memberId = StaticMemberId("member-1")
    private val ttl = Duration.ofSeconds(30)
    private val baseTime = Instant.parse("2026-01-01T00:00:00Z")

    private val timeProvider = FixedTimeProvider(baseTime)
    private val repository = InMemoryLeaseRepository()
    private val waitQueue = InMemoryWaitQueue()
    private val listener = RecordingEventListener()

    private val registry = DefaultLeaseRegistry(
        repository = repository,
        waitQueue = waitQueue,
        timeProvider = timeProvider,
        defaultTtl = ttl,
        listeners = listOf(listener)
    )

    private fun seedFreeLease(
        group: GroupId = groupId,
        member: StaticMemberId = memberId
    ): Lease {
        val lease = Lease(staticMemberId = member, groupId = group, ttl = ttl)
        return repository.save(lease)
    }

    private fun seedLeasedLease(
        group: GroupId = groupId,
        member: StaticMemberId = memberId,
        holder: HolderId = holderId
    ): Lease {
        val lease = Lease(
            staticMemberId = member,
            groupId = group,
            status = LeaseStatus.LEASED,
            holderId = holder,
            leasedAt = baseTime,
            lastHeartbeat = baseTime,
            ttl = ttl
        )
        return repository.save(lease)
    }

    @Nested
    inner class Acquire {

        @Test
        fun `returns free lease when available`() {
            seedFreeLease()

            val result = registry.acquire(groupId, holderId)

            assertNotNull(result)
            assertTrue(result.isLeased())
            assertTrue(result.isHeldBy(holderId))
        }

        @Test
        fun `returns null when no free lease and no wait`() {
            val result = registry.acquire(groupId, holderId)

            assertNull(result)
        }

        @Test
        fun `returns null when no free lease and wait times out`() {
            val result = registry.acquire(groupId, holderId, Duration.ofMillis(50))

            assertNull(result)
        }

        @Test
        fun `fires LeaseAcquired event on success`() {
            seedFreeLease()

            registry.acquire(groupId, holderId)

            assertEquals(1, listener.events.size)
            val event = listener.events.first()
            assertTrue(event is LeaseAcquired)
            assertEquals(groupId, event.groupId)
            assertEquals(memberId, event.staticMemberId)
            assertEquals(holderId, event.holderId)
        }
    }

    @Nested
    inner class Register {

        @Test
        fun `creates new lease in LEASED state`() {
            val result = registry.register(groupId, memberId, holderId)

            assertTrue(result.isLeased())
            assertTrue(result.isHeldBy(holderId))
            assertEquals(memberId, result.staticMemberId)
            assertEquals(baseTime, result.leasedAt)
        }

        @Test
        fun `fires LeaseAcquired event`() {
            registry.register(groupId, memberId, holderId)

            assertEquals(1, listener.events.size)
            val event = listener.events.first()
            assertTrue(event is LeaseAcquired)
            assertEquals(holderId, event.holderId)
        }

        @Test
        fun `throws when lease already exists`() {
            registry.register(groupId, memberId, holderId)

            assertThrows<LeaseAlreadyExistsException> {
                registry.register(groupId, memberId, HolderId("other-pod"))
            }
        }
    }

    @Nested
    inner class Release {

        @Test
        fun `transitions lease to FREE`() {
            seedLeasedLease()

            registry.release(groupId, memberId, holderId)

            val lease = repository.findByGroupAndMemberId(groupId, memberId)
            assertNotNull(lease)
            assertTrue(lease.isFree())
        }

        @Test
        fun `fires LeaseReleased event`() {
            seedLeasedLease()

            registry.release(groupId, memberId, holderId)

            assertEquals(1, listener.events.size)
            val event = listener.events.first()
            assertTrue(event is LeaseReleased)
            assertEquals(holderId, event.previousHolderId)
        }

        @Test
        fun `throws when lease not found`() {
            assertThrows<LeaseNotFoundException> {
                registry.release(groupId, memberId, holderId)
            }
        }

        @Test
        fun `throws when wrong holder`() {
            seedLeasedLease()

            assertThrows<UnauthorizedReleaseException> {
                registry.release(groupId, memberId, HolderId("wrong-pod"))
            }
        }
    }

    @Nested
    inner class Heartbeat {

        @Test
        fun `updates lastHeartbeat timestamp`() {
            seedLeasedLease()
            timeProvider.advance(Duration.ofSeconds(10))

            registry.heartbeat(groupId, memberId, holderId)

            val lease = repository.findByGroupAndMemberId(groupId, memberId)
            assertNotNull(lease)
            assertEquals(baseTime.plusSeconds(10), lease.lastHeartbeat)
        }

        @Test
        fun `throws when lease not found`() {
            assertThrows<LeaseNotFoundException> {
                registry.heartbeat(groupId, memberId, holderId)
            }
        }

        @Test
        fun `throws when wrong holder`() {
            seedLeasedLease()

            assertThrows<UnauthorizedReleaseException> {
                registry.heartbeat(groupId, memberId, HolderId("wrong-pod"))
            }
        }
    }

    @Nested
    inner class ExpireStaleLeases {

        @Test
        fun `expires leases past TTL`() {
            seedLeasedLease()
            timeProvider.advance(Duration.ofSeconds(31))

            val expired = registry.expireStaleLeases()

            assertEquals(1, expired.size)
            assertTrue(expired.first().isFree())
        }

        @Test
        fun `does not expire leases within TTL`() {
            seedLeasedLease()
            timeProvider.advance(Duration.ofSeconds(10))

            val expired = registry.expireStaleLeases()

            assertTrue(expired.isEmpty())
        }

        @Test
        fun `fires LeaseExpired event for each expired lease`() {
            seedLeasedLease()
            seedLeasedLease(member = StaticMemberId("member-2"))
            timeProvider.advance(Duration.ofSeconds(31))

            registry.expireStaleLeases()

            assertEquals(2, listener.events.size)
            assertTrue(listener.events.all { it is LeaseExpired })
        }
    }
}
