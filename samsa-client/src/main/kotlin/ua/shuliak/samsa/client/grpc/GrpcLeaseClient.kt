package ua.shuliak.samsa.client.grpc

import io.grpc.ManagedChannel
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.ClientLease
import ua.shuliak.samsa.client.mapper.toClientLease
import com.google.protobuf.Duration as ProtoDuration
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.HeartbeatRequest
import ua.shuliak.samsa.proto.v1.LeaseServiceGrpc
import ua.shuliak.samsa.proto.v1.RegisterRequest
import ua.shuliak.samsa.proto.v1.ReleaseRequest
import java.time.Duration
import java.util.concurrent.TimeUnit

/**
 * Thin wrapper over the gRPC blocking stub.
 *
 * Translates between plain string parameters and proto request/response types.
 * All methods throw [io.grpc.StatusRuntimeException] on server errors.
 */
internal open class GrpcLeaseClient(channel: ManagedChannel) {

    private val log = LoggerFactory.getLogger(GrpcLeaseClient::class.java)

    private val stub: LeaseServiceGrpc.LeaseServiceBlockingStub =
        LeaseServiceGrpc.newBlockingStub(channel)

    /**
     * Attempt to acquire a free lease for the group.
     * Returns null if no free ID is available within the optional [waitTimeout].
     */
    open fun acquire(groupId: String, holderId: String, waitTimeout: Duration? = null): ClientLease? {
        log.info("[GRPC-CLIENT] acquire: group={}, holder={}, waitTimeout={}", groupId, holderId, waitTimeout)
        val startMs = System.currentTimeMillis()
        val request = AcquireRequest.newBuilder()
            .setGroupId(groupId)
            .setHolderId(holderId)
            .apply {
                if (waitTimeout != null) {
                    setWaitTimeout(
                        ProtoDuration.newBuilder()
                            .setSeconds(waitTimeout.seconds)
                            .setNanos(waitTimeout.nano)
                            .build()
                    )
                }
            }
            .build()

        val callStub = if (waitTimeout != null) {
            stub.withDeadlineAfter(waitTimeout.toMillis() + 5000, TimeUnit.MILLISECONDS)
        } else {
            stub
        }
        val response = callStub.acquire(request)
        val elapsed = System.currentTimeMillis() - startMs
        val result = if (response.hasLease()) response.lease.toClientLease() else null
        if (result != null) {
            log.info("[GRPC-CLIENT] acquire succeeded: group={}, holder={}, memberId={}, elapsed={}ms",
                groupId, holderId, result.staticMemberId, elapsed)
        } else {
            log.warn("[GRPC-CLIENT] acquire returned no lease: group={}, holder={}, elapsed={}ms", groupId, holderId, elapsed)
        }
        return result
    }

    /** Register a new lease with the given static member ID. */
    open fun register(groupId: String, staticMemberId: String, holderId: String): ClientLease {
        log.info("[GRPC-CLIENT] register: group={}, memberId={}, holder={}", groupId, staticMemberId, holderId)
        val startMs = System.currentTimeMillis()
        val request = RegisterRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(staticMemberId)
            .setHolderId(holderId)
            .build()

        val result = stub.register(request).lease.toClientLease()
        val elapsed = System.currentTimeMillis() - startMs
        log.info("[GRPC-CLIENT] register succeeded: group={}, memberId={}, elapsed={}ms", groupId, staticMemberId, elapsed)
        return result
    }

    /** Release a lease. */
    open fun release(groupId: String, staticMemberId: String, holderId: String) {
        log.info("[GRPC-CLIENT] release: group={}, memberId={}, holder={}", groupId, staticMemberId, holderId)
        val startMs = System.currentTimeMillis()
        val request = ReleaseRequest.newBuilder()
            .setGroupId(groupId)
            .setStaticMemberId(staticMemberId)
            .setHolderId(holderId)
            .build()

        stub.release(request)
        val elapsed = System.currentTimeMillis() - startMs
        log.info("[GRPC-CLIENT] release completed: group={}, memberId={}, elapsed={}ms", groupId, staticMemberId, elapsed)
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
