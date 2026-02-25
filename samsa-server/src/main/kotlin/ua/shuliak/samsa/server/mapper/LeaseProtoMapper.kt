package ua.shuliak.samsa.server.mapper

import com.google.protobuf.Duration as ProtoDuration
import com.google.protobuf.Timestamp as ProtoTimestamp
import ua.shuliak.samsa.core.model.Lease as DomainLease
import ua.shuliak.samsa.core.model.LeaseStatus as DomainLeaseStatus
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.AcquireResponse
import ua.shuliak.samsa.proto.v1.Lease as ProtoLease
import ua.shuliak.samsa.proto.v1.LeaseStatus as ProtoLeaseStatus
import ua.shuliak.samsa.proto.v1.RegisterResponse
import java.time.Duration
import java.time.Instant

// --- Domain → Proto ---

fun DomainLease.toProto(): ProtoLease =
    ProtoLease.newBuilder().apply {
        staticMemberId = this@toProto.staticMemberId.value
        groupId = this@toProto.groupId.value
        status = this@toProto.status.toProto()
        this@toProto.holderId?.let { setHolderId(it.value) }
        this@toProto.leasedAt?.let { setLeasedAt(it.toProtoTimestamp()) }
        this@toProto.lastHeartbeat?.let { setLastHeartbeat(it.toProtoTimestamp()) }
        ttl = this@toProto.ttl.toProtoDuration()
    }.build()

fun DomainLeaseStatus.toProto(): ProtoLeaseStatus = when (this) {
    DomainLeaseStatus.FREE -> ProtoLeaseStatus.LEASE_STATUS_FREE
    DomainLeaseStatus.LEASED -> ProtoLeaseStatus.LEASE_STATUS_LEASED
}

// --- Response builders ---

fun DomainLease?.toAcquireResponse(): AcquireResponse =
    AcquireResponse.newBuilder().apply {
        this@toAcquireResponse?.let { setLease(it.toProto()) }
    }.build()

fun DomainLease.toRegisterResponse(): RegisterResponse =
    RegisterResponse.newBuilder()
        .setLease(toProto())
        .build()

// --- Time conversions ---

fun Instant.toProtoTimestamp(): ProtoTimestamp =
    ProtoTimestamp.newBuilder()
        .setSeconds(epochSecond)
        .setNanos(nano)
        .build()

fun ProtoTimestamp.toDomain(): Instant =
    Instant.ofEpochSecond(seconds, nanos.toLong())

fun Duration.toProtoDuration(): ProtoDuration =
    ProtoDuration.newBuilder()
        .setSeconds(seconds)
        .setNanos(nano)
        .build()

fun ProtoDuration.toDomain(): Duration =
    Duration.ofSeconds(seconds, nanos.toLong())

// --- Request helpers ---

fun AcquireRequest.waitTimeoutOrNull(): Duration? =
    if (hasWaitTimeout()) waitTimeout.toDomain() else null
