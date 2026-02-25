package ua.shuliak.samsa.client.grpc

import io.grpc.ManagedChannel
import ua.shuliak.samsa.client.ClientLease
import ua.shuliak.samsa.client.mapper.toClientLease
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.HeartbeatRequest
import ua.shuliak.samsa.proto.v1.LeaseServiceGrpc
import ua.shuliak.samsa.proto.v1.RegisterRequest
import ua.shuliak.samsa.proto.v1.ReleaseRequest

/**
 * Thin wrapper over the gRPC blocking stub.
 *
 * Translates between plain string parameters and proto request/response types.
 * All methods throw [io.grpc.StatusRuntimeException] on server errors.
 */
internal open class GrpcLeaseClient(channel: ManagedChannel) {

    private val stub: LeaseServiceGrpc.LeaseServiceBlockingStub =
        LeaseServiceGrpc.newBlockingStub(channel)

    /**
     * Attempt to acquire a free lease for the group.
     * Returns null if no free ID is available (does not wait).
     */
    open fun acquire(groupId: String, holderId: String): ClientLease? {
        val request = AcquireRequest.newBuilder()
            .setGroupId(groupId)
            .setHolderId(holderId)
            .build()

        val response = stub.acquire(request)
        return if (response.hasLease()) response.lease.toClientLease() else null
    }

    /** Register a new lease with the given static member ID. */
    open fun register(groupId: String, staticMemberId: String, holderId: String): ClientLease {
        val request = RegisterRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(staticMemberId)
            .setHolderId(holderId)
            .build()

        return stub.register(request).lease.toClientLease()
    }

    /** Release a lease. */
    open fun release(groupId: String, staticMemberId: String, holderId: String) {
        val request = ReleaseRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(staticMemberId)
            .setHolderId(holderId)
            .build()

        stub.release(request)
    }

    /** Send a heartbeat for an active lease. */
    open fun heartbeat(groupId: String, staticMemberId: String, holderId: String) {
        val request = HeartbeatRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(staticMemberId)
            .setHolderId(holderId)
            .build()

        stub.heartbeat(request)
    }
}
