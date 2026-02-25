package ua.shuliak.samsa.server.mapper

import org.junit.jupiter.api.Nested
import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.StaticMemberId
import ua.shuliak.samsa.core.model.LeaseStatus as DomainLeaseStatus
import ua.shuliak.samsa.core.model.Lease as DomainLease
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.LeaseStatus as ProtoLeaseStatus
import com.google.protobuf.Duration as ProtoDuration
import com.google.protobuf.Timestamp as ProtoTimestamp
import java.time.Duration
import java.time.Instant
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class LeaseProtoMapperTest {

    @Nested
    inner class LeaseToProto {

        @Test
        fun `leased lease with all fields maps to proto`() {
            val now = Instant.parse("2025-01-15T10:30:00.123456789Z")
            val lease = DomainLease(
                staticMemberId = StaticMemberId("member-1"),
                groupId = GroupId("group-1"),
                status = DomainLeaseStatus.LEASED,
                holderId = HolderId("holder-1"),
                leasedAt = now,
                lastHeartbeat = now.plusSeconds(10),
                ttl = Duration.ofSeconds(30)
            )

            val proto = lease.toProto()

            assertEquals("member-1", proto.staticMemberId)
            assertEquals("group-1", proto.groupId)
            assertEquals(ProtoLeaseStatus.LEASE_STATUS_LEASED, proto.status)
            assertEquals("holder-1", proto.holderId)
            assertTrue(proto.hasLeasedAt())
            assertTrue(proto.hasLastHeartbeat())
            assertEquals(30, proto.ttl.seconds)
        }

        @Test
        fun `free lease with null optionals maps to proto without optional fields`() {
            val lease = DomainLease(
                staticMemberId = StaticMemberId("member-2"),
                groupId = GroupId("group-1"),
                ttl = Duration.ofSeconds(30)
            )

            val proto = lease.toProto()

            assertEquals("member-2", proto.staticMemberId)
            assertEquals(ProtoLeaseStatus.LEASE_STATUS_FREE, proto.status)
            assertFalse(proto.hasHolderId())
            assertFalse(proto.hasLeasedAt())
            assertFalse(proto.hasLastHeartbeat())
        }
    }

    @Nested
    inner class LeaseStatusMapping {

        @Test
        fun `FREE maps to LEASE_STATUS_FREE`() {
            assertEquals(ProtoLeaseStatus.LEASE_STATUS_FREE, DomainLeaseStatus.FREE.toProto())
        }

        @Test
        fun `LEASED maps to LEASE_STATUS_LEASED`() {
            assertEquals(ProtoLeaseStatus.LEASE_STATUS_LEASED, DomainLeaseStatus.LEASED.toProto())
        }
    }

    @Nested
    inner class ResponseBuilders {

        @Test
        fun `null lease produces AcquireResponse without lease field`() {
            val response = (null as DomainLease?).toAcquireResponse()

            assertFalse(response.hasLease())
        }

        @Test
        fun `non-null lease produces AcquireResponse with lease field`() {
            val lease = leasedLease()

            val response = lease.toAcquireResponse()

            assertTrue(response.hasLease())
            assertEquals("member-1", response.lease.staticMemberId)
        }

        @Test
        fun `RegisterResponse contains the lease`() {
            val lease = leasedLease()

            val response = lease.toRegisterResponse()

            assertEquals("member-1", response.lease.staticMemberId)
            assertEquals(ProtoLeaseStatus.LEASE_STATUS_LEASED, response.lease.status)
        }
    }

    @Nested
    inner class TimestampRoundTrip {

        @Test
        fun `Instant to ProtoTimestamp preserves seconds and nanos`() {
            val instant = Instant.ofEpochSecond(1_700_000_000, 123_456_789)

            val proto = instant.toProtoTimestamp()

            assertEquals(1_700_000_000, proto.seconds)
            assertEquals(123_456_789, proto.nanos)
        }

        @Test
        fun `ProtoTimestamp to Instant preserves seconds and nanos`() {
            val proto = ProtoTimestamp.newBuilder()
                .setSeconds(1_700_000_000)
                .setNanos(999_999_999)
                .build()

            val instant = proto.toDomain()

            assertEquals(1_700_000_000, instant.epochSecond)
            assertEquals(999_999_999, instant.nano)
        }

        @Test
        fun `Instant round-trips through ProtoTimestamp`() {
            val original = Instant.ofEpochSecond(1_700_000_000, 123_456_789)

            val roundTripped = original.toProtoTimestamp().toDomain()

            assertEquals(original, roundTripped)
        }
    }

    @Nested
    inner class DurationRoundTrip {

        @Test
        fun `Duration to ProtoDuration preserves seconds and nanos`() {
            val duration = Duration.ofSeconds(30, 500_000_000)

            val proto = duration.toProtoDuration()

            assertEquals(30, proto.seconds)
            assertEquals(500_000_000, proto.nanos)
        }

        @Test
        fun `ProtoDuration to Duration preserves seconds and nanos`() {
            val proto = ProtoDuration.newBuilder()
                .setSeconds(60)
                .setNanos(250_000_000)
                .build()

            val duration = proto.toDomain()

            assertEquals(60, duration.seconds)
            assertEquals(250_000_000, duration.nano)
        }

        @Test
        fun `Duration round-trips through ProtoDuration`() {
            val original = Duration.ofSeconds(45, 123_000_000)

            val roundTripped = original.toProtoDuration().toDomain()

            assertEquals(original, roundTripped)
        }
    }

    @Nested
    inner class WaitTimeoutHelper {

        @Test
        fun `waitTimeoutOrNull returns null when not set`() {
            val request = AcquireRequest.newBuilder()
                .setGroupId("g")
                .setHolderId("h")
                .build()

            assertNull(request.waitTimeoutOrNull())
        }

        @Test
        fun `waitTimeoutOrNull returns duration when set`() {
            val request = AcquireRequest.newBuilder()
                .setGroupId("g")
                .setHolderId("h")
                .setWaitTimeout(ProtoDuration.newBuilder().setSeconds(5).build())
                .build()

            val timeout = request.waitTimeoutOrNull()

            assertEquals(Duration.ofSeconds(5), timeout)
        }
    }

    // --- Fixtures ---

    private fun leasedLease(): DomainLease {
        val now = Instant.now()
        return DomainLease(
            staticMemberId = StaticMemberId("member-1"),
            groupId = GroupId("group-1"),
            status = DomainLeaseStatus.LEASED,
            holderId = HolderId("holder-1"),
            leasedAt = now,
            lastHeartbeat = now,
            ttl = Duration.ofSeconds(30)
        )
    }
}
