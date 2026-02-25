package ua.shuliak.samsa.core.model

import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.time.Duration
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class LeaseTest {

    private val groupId = GroupId("test-group")
    private val memberId = StaticMemberId("member-1")
    private val holderId = HolderId("pod-1")
    private val ttl = Duration.ofSeconds(30)
    private val now = Instant.parse("2026-01-01T00:00:00Z")

    private fun freeLease() = Lease(
        staticMemberId = memberId,
        groupId = groupId,
        ttl = ttl
    )

    private fun leasedLease() = freeLease().acquire(holderId, now)

    @Nested
    inner class StatusChecks {

        @Test
        fun `new lease is FREE`() {
            val lease = freeLease()
            assertTrue(lease.isFree())
            assertFalse(lease.isLeased())
        }

        @Test
        fun `acquired lease is LEASED`() {
            val lease = leasedLease()
            assertFalse(lease.isFree())
            assertTrue(lease.isLeased())
        }
    }

    @Nested
    inner class Acquire {

        @Test
        fun `acquire from FREE sets holder and timestamps`() {
            val acquired = freeLease().acquire(holderId, now)

            assertEquals(LeaseStatus.LEASED, acquired.status)
            assertEquals(holderId, acquired.holderId)
            assertEquals(now, acquired.leasedAt)
            assertEquals(now, acquired.lastHeartbeat)
        }

        @Test
        fun `acquire from LEASED throws`() {
            assertThrows<IllegalStateException> {
                leasedLease().acquire(HolderId("other"), now)
            }
        }
    }

    @Nested
    inner class Release {

        @Test
        fun `release from LEASED clears holder and timestamps`() {
            val released = leasedLease().release()

            assertEquals(LeaseStatus.FREE, released.status)
            assertNull(released.holderId)
            assertNull(released.leasedAt)
            assertNull(released.lastHeartbeat)
        }

        @Test
        fun `release from FREE throws`() {
            assertThrows<IllegalStateException> {
                freeLease().release()
            }
        }
    }

    @Nested
    inner class Heartbeat {

        @Test
        fun `heartbeat updates lastHeartbeat`() {
            val later = now.plusSeconds(10)
            val updated = leasedLease().heartbeat(later)

            assertEquals(later, updated.lastHeartbeat)
            assertEquals(now, updated.leasedAt)
        }

        @Test
        fun `heartbeat on FREE throws`() {
            assertThrows<IllegalStateException> {
                freeLease().heartbeat(now)
            }
        }
    }

    @Nested
    inner class Expiration {

        @Test
        fun `lease is not expired before TTL`() {
            val lease = leasedLease()
            val beforeExpiry = now.plusSeconds(29)

            assertFalse(lease.isExpired(beforeExpiry))
        }

        @Test
        fun `lease is expired after TTL`() {
            val lease = leasedLease()
            val afterExpiry = now.plusSeconds(31)

            assertTrue(lease.isExpired(afterExpiry))
        }

        @Test
        fun `expiration uses lastHeartbeat when available`() {
            val heartbeatTime = now.plusSeconds(10)
            val lease = leasedLease().heartbeat(heartbeatTime)

            assertFalse(lease.isExpired(heartbeatTime.plusSeconds(29)))
            assertTrue(lease.isExpired(heartbeatTime.plusSeconds(31)))
        }

        @Test
        fun `FREE lease is never expired`() {
            assertFalse(freeLease().isExpired(now.plusSeconds(9999)))
        }
    }

    @Nested
    inner class HeldBy {

        @Test
        fun `isHeldBy returns true for correct holder`() {
            assertTrue(leasedLease().isHeldBy(holderId))
        }

        @Test
        fun `isHeldBy returns false for wrong holder`() {
            assertFalse(leasedLease().isHeldBy(HolderId("other-pod")))
        }

        @Test
        fun `isHeldBy returns false for FREE lease`() {
            assertFalse(freeLease().isHeldBy(holderId))
        }
    }
}
