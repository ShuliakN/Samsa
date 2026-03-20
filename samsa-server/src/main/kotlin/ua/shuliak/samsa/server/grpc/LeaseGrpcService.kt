package ua.shuliak.samsa.server.grpc

import io.grpc.Status
import io.grpc.stub.StreamObserver
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import ua.shuliak.samsa.core.exception.LeaseAlreadyExistsException
import ua.shuliak.samsa.core.exception.LeaseNotFoundException
import ua.shuliak.samsa.core.exception.UnauthorizedReleaseException
import ua.shuliak.samsa.core.model.GroupId
import ua.shuliak.samsa.core.model.HolderId
import ua.shuliak.samsa.core.model.StaticMemberId
import ua.shuliak.samsa.core.service.LeaseRegistry
import ua.shuliak.samsa.proto.v1.AcquireRequest
import ua.shuliak.samsa.proto.v1.AcquireResponse
import ua.shuliak.samsa.proto.v1.HeartbeatRequest
import ua.shuliak.samsa.proto.v1.HeartbeatResponse
import ua.shuliak.samsa.proto.v1.LeaseServiceGrpc
import ua.shuliak.samsa.proto.v1.RegisterRequest
import ua.shuliak.samsa.proto.v1.RegisterResponse
import ua.shuliak.samsa.proto.v1.ReleaseRequest
import ua.shuliak.samsa.proto.v1.ReleaseResponse
import ua.shuliak.samsa.server.mapper.toAcquireResponse
import ua.shuliak.samsa.server.mapper.toRegisterResponse
import ua.shuliak.samsa.server.mapper.waitTimeoutOrNull
import java.time.Duration

class LeaseGrpcService(
    private val registry: LeaseRegistry
) : LeaseServiceGrpc.LeaseServiceImplBase() {

    private val log = LoggerFactory.getLogger(LeaseGrpcService::class.java)

    companion object {
        val MAX_WAIT_TIMEOUT: Duration = Duration.ofSeconds(30)
    }

    override fun acquire(request: AcquireRequest, observer: StreamObserver<AcquireResponse>) {
        val waitTimeout = request.waitTimeoutOrNull()
        log.info("[GRPC] Acquire RPC: group={}, holder={}, waitTimeout={}", request.groupId, request.holderId, waitTimeout)
        if (waitTimeout != null && waitTimeout > MAX_WAIT_TIMEOUT) {
            observer.onError(
                IllegalArgumentException("waitTimeout must not exceed $MAX_WAIT_TIMEOUT, got $waitTimeout")
                    .toGrpcStatus()
            )
            return
        }

        if (waitTimeout == null) {
            handleDirect(observer) {
                registry.acquire(GroupId(request.groupId), HolderId(request.holderId), null)
                    .toAcquireResponse()
            }
        } else {
            Mono.fromCallable {
                registry.acquire(GroupId(request.groupId), HolderId(request.holderId), waitTimeout)
                    .toAcquireResponse()
            }
                .subscribeOn(Schedulers.boundedElastic())
                .handleReactive(observer)
        }
    }

    override fun register(request: RegisterRequest, observer: StreamObserver<RegisterResponse>) {
        log.info("[GRPC] Register RPC: group={}, memberId={}, holder={}", request.groupId, request.staticMemberId, request.holderId)
        handleDirect(observer) {
            registry.register(
                GroupId(request.groupId),
                StaticMemberId(request.staticMemberId),
                HolderId(request.holderId)
            ).toRegisterResponse()
        }
    }

    override fun release(request: ReleaseRequest, observer: StreamObserver<ReleaseResponse>) {
        log.info("[GRPC] Release RPC: group={}, memberId={}, holder={}", request.groupId, request.staticMemberId, request.holderId)
        handleDirect(observer) {
            registry.release(
                GroupId(request.groupId),
                StaticMemberId(request.staticMemberId),
                HolderId(request.holderId)
            )
            ReleaseResponse.getDefaultInstance()
        }
    }

    override fun heartbeat(request: HeartbeatRequest, observer: StreamObserver<HeartbeatResponse>) {
        handleDirect(observer) {
            registry.heartbeat(
                GroupId(request.groupId),
                StaticMemberId(request.staticMemberId),
                HolderId(request.holderId)
            )
            HeartbeatResponse.getDefaultInstance()
        }
    }

    private inline fun <T> handleDirect(observer: StreamObserver<T>, block: () -> T) {
        try {
            val value = block()
            observer.onNext(value)
            observer.onCompleted()
        } catch (e: Exception) {
            log.warn("[GRPC] RPC failed: {}", e.message)
            observer.onError(e.toGrpcStatus())
        }
    }

    private fun <T : Any> Mono<T>.handleReactive(observer: StreamObserver<T>) {
        subscribe(
            { value ->
                observer.onNext(value)
                observer.onCompleted()
            },
            { error ->
                log.warn("[GRPC] Reactive RPC failed: {}", error.message)
                observer.onError(error.toGrpcStatus())
            }
        )
    }

    private fun Throwable.toGrpcStatus(): Throwable = when (this) {
        is IllegalArgumentException ->
            Status.INVALID_ARGUMENT.withDescription(message).asException()
        is LeaseNotFoundException ->
            Status.NOT_FOUND.withDescription(message).asException()
        is LeaseAlreadyExistsException ->
            Status.ALREADY_EXISTS.withDescription(message).asException()
        is UnauthorizedReleaseException ->
            Status.PERMISSION_DENIED.withDescription(message).asException()
        else ->
            Status.INTERNAL.withDescription(message).asException()
    }
}
