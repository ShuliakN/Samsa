package ua.shuliak.samsa.client.mapper

import ua.shuliak.samsa.proto.v1.Lease as ProtoLease
import ua.shuliak.samsa.proto.v1.LeaseStatus as ProtoLeaseStatus
import com.google.protobuf.Duration as ProtoDuration
import com.google.protobuf.Timestamp as ProtoTimestamp
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ClientLeaseMapperTest {

    @Test
    fun `maps proto lease to ClientLease with all fields`() {
        val proto = ProtoLease.newBuilder()
            .setStaticMemberId("member-1")
            .setGroupId("group-1")
            .setStatus(ProtoLeaseStatus.LEASE_STATUS_LEASED)
            .setHolderId("holder-1")
            .setLeasedAt(ProtoTimestamp.newBuilder().setSeconds(1000).build())
            .setLastHeartbeat(ProtoTimestamp.newBuilder().setSeconds(1010).build())
            .setTtl(ProtoDuration.newBuilder().setSeconds(30).build())
            .build()

        val lease = proto.toClientLease()

        assertEquals("member-1", lease.staticMemberId)
        assertEquals("group-1", lease.groupId)
        assertEquals("holder-1", lease.holderId)
        assertTrue(lease.connected)
    }

    @Test
    fun `maps proto lease with minimal fields`() {
        val proto = ProtoLease.newBuilder()
            .setStaticMemberId("member-2")
            .setGroupId("group-2")
            .setHolderId("holder-2")
            .build()

        val lease = proto.toClientLease()

        assertEquals("member-2", lease.staticMemberId)
        assertEquals("group-2", lease.groupId)
        assertEquals("holder-2", lease.holderId)
        assertTrue(lease.connected)
    }
}
