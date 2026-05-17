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
        fun `release from LEASED clears holder and leasedAt but sets lastHeartbeat to now`() {
            val releaseTime = now.plusSeconds(5)
            val released = leasedLease().release(releaseTime)

            assertEquals(LeaseStatus.FREE, released.status)
            assertNull(released.holderId)
            assertNull(released.leasedAt)
            assertEquals(releaseTime, released.lastHeartbeat)
        }

        @Test
        fun `release from FREE throws`() {
            assertThrows<IllegalStateException> {
                freeLease().release(now)
            }
        }
    }

    @Nested
    inner class Expire {

        @Test
        fun `expire from LEASED clears holder and leasedAt`() {
            val expired = leasedLease().expire()

            assertEquals(LeaseStatus.FREE, expired.status)
            assertNull(expired.holderId)
            assertNull(expired.leasedAt)
        }

        @Test
        fun `expire from LEASED preserves lastHeartbeat from before`() {
            val t1 = now.plusSeconds(7)
            val lease = leasedLease().heartbeat(t1)

            val expired = lease.expire()

            assertEquals(t1, expired.lastHeartbeat)
        }

        @Test
        fun `expire from FREE throws`() {
            assertThrows<IllegalStateException> {
                freeLease().expire()
            }
        }
    }

    @Nested
    inner class EligibleForRemoval {

        private val tRemove = Duration.ofSeconds(60)

        @Test
        fun `isEligibleForRemoval true after T_remove for FREE lease`() {
            val t1 = now.plusSeconds(10)
            val freed = leasedLease().heartbeat(t1).expire()

            assertTrue(freed.isEligibleForRemoval(t1.plusSeconds(61), tRemove))
        }

        @Test
        fun `isEligibleForRemoval true after T_remove for LEASED lease`() {
            val lease = leasedLease()
            assertTrue(lease.isEligibleForRemoval(now.plusSeconds(61), tRemove))
        }

        @Test
        fun `isEligibleForRemoval false within T_remove for LEASED`() {
            val lease = leasedLease()
            assertFalse(lease.isEligibleForRemoval(now.plusSeconds(59), tRemove))
        }

        @Test
        fun `isEligibleForRemoval false within T_remove for FREE`() {
            val t1 = now.plusSeconds(10)
            val freed = leasedLease().heartbeat(t1).expire()
            assertFalse(freed.isEligibleForRemoval(t1.plusSeconds(59), tRemove))
        }

        @Test
        fun `isEligibleForRemoval uses lastHeartbeat from before expire`() {
            val t1 = now.plusSeconds(10)
            val lease = leasedLease().heartbeat(t1)
            val expired = lease.expire()

            // Removal threshold is measured from the real heartbeat (t1), not from the expire moment.
            assertFalse(expired.isEligibleForRemoval(t1.plus(tRemove), tRemove))
            assertTrue(expired.isEligibleForRemoval(t1.plus(tRemove).plusSeconds(1), tRemove))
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
