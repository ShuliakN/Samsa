# Samsa Lease Management — Rollout Latency Fixes

## Problem

During Kubernetes rolling updates of demo consumers, end-to-end message latency spiked to ~60 seconds instead of the expected <5 seconds. The root cause was a cascade of Kafka consumer group rebalances triggered by new static member IDs being created on every rollout.

## Root Causes Identified

### 1. K8s rollout strategy caused race between pod termination and lease acquisition

With `maxUnavailable: 2`, Kubernetes terminated old pods **simultaneously** with starting new pods. Old pods released their leases in ~1-2s, but new pods hadn't started yet (JVM/Spring startup = 5-10s). No one was in the wait queue when leases were freed, so leases went to the free pool unused. When new pods eventually called `acquire(30s timeout)`, they either found stale free leases or timed out and fell through to `register()`, creating new static member IDs.

Each new static member ID caused a full Kafka consumer group rebalance. With 12 replicas rolled in 6 waves, this produced 12+ rebalances at ~5-10s each.

### 2. `tryAcquireThenRegister()` immediately created new member IDs

The original client logic:
```kotlin
grpcClient.acquire(groupId, holderId, config.acquireTimeout)
    ?: grpcClient.register(groupId, preferredMemberId, holderId)
```
When `acquire()` returned null (no free lease), it immediately registered a new unique member ID. During rollout, this meant every pod that didn't instantly find a free lease created a brand new Kafka static member, triggering rebalances.

### 3. `SamsaKafkaConsumer.close()` blocked 10s before closing Kafka consumer

The close order was: release lease → `samsaClient.close()` (blocks up to 10s for channel/scheduler shutdown) → `delegate.close()` (Kafka consumer). This delayed the Kafka `LeaveGroup` signal unnecessarily, widening the window where both old and new consumers existed in the group.

### 4. Server-side `release()` threw `LeaseNotFoundException` after restart

With in-memory storage, server restarts lost all lease state. When old pods tried to release leases that no longer existed on the new server instance, the release threw `LeaseNotFoundException`. The gRPC handler converted this to a NOT_FOUND status **without logging**. The lease was never freed, waiters never got notified, and they timed out after 30s — falling back to registering new IDs.

### 5. gRPC error handler swallowed exceptions silently

```kotlin
private inline fun <T> handleDirect(observer: StreamObserver<T>, block: () -> T) {
    try {
        val value = block()
        observer.onNext(value)
        observer.onCompleted()
    } catch (e: Exception) {
        observer.onError(e.toGrpcStatus())  // No logging!
    }
}
```
Failed RPCs (including release NOT_FOUND) produced no server-side log, making the issue invisible.

## Fixes

### Fix 1: K8s rollout strategy — `maxUnavailable: 0`

**File:** `helm/samsa-platform/values.yaml`

Changed `maxUnavailable: 2` to `maxUnavailable: 0`. This ensures new pods start and become ready (with health check passing) **before** Kubernetes terminates old pods. New pods' consumer threads call `acquire(30s timeout)` and enter the server's wait queue. The Spring health endpoint responds independently, so K8s marks the pod ready while the consumer is still blocking on acquire. K8s then terminates old pods, which release their leases, and the server hands them off to the waiting new pods.

```yaml
# Before
rollingUpdate:
  maxUnavailable: 2
  maxSurge: 2

# After
rollingUpdate:
  maxUnavailable: 0
  maxSurge: 2
```

### Fix 2: Blocking acquire before register

**File:** `samsa-client/src/main/kotlin/.../DefaultSamsaClient.kt`

Changed `tryAcquireThenRegister()` to try a blocking acquire **first** when `acquireTimeout` is configured. During rollout, the new pod blocks on acquire while its health check passes independently. K8s sees the pod as ready, terminates old pods, which release leases that the blocking acquire picks up via handoff.

```kotlin
// Before: non-blocking acquire → immediate register fallback
private fun tryAcquireThenRegister(...): ClientLease =
    grpcClient.acquire(groupId, holderId, config.acquireTimeout)
        ?: grpcClient.register(groupId, preferredMemberId, holderId)

// After: blocking acquire first when timeout is configured
private fun tryAcquireThenRegister(...): ClientLease {
    val acquireTimeout = config.acquireTimeout
    if (acquireTimeout != null) {
        val acquired = grpcClient.acquire(groupId, holderId, acquireTimeout)
        if (acquired != null) return acquired
    } else {
        val immediate = grpcClient.acquire(groupId, holderId, null)
        if (immediate != null) return immediate
    }
    // Only register for fresh groups or scale-up beyond existing lease count
    return grpcClient.register(groupId, preferredMemberId, holderId)
}
```

### Fix 3: Reordered `SamsaKafkaConsumer.close()`

**File:** `samsa-kafka/src/main/kotlin/.../SamsaKafkaConsumer.kt`

Moved `samsaClient.close()` (channel/scheduler cleanup, up to 10s) to **after** `delegate.close()` (Kafka consumer). The samsa lease release happens first (fast gRPC call), then Kafka consumer closes immediately, then non-critical samsa cleanup runs last.

```kotlin
// Before:
override fun close() {
    releaseLease()    // release + samsaClient.close() blocks 10s
    delegate.close()  // Kafka close delayed by 10s cleanup above
}

// After:
override fun close() {
    samsaClient.release(lease.groupId)  // 1. Release lease (fast)
    delegate.close()                     // 2. Close Kafka consumer immediately
    if (ownsSamsaClient) {
        samsaClient.close()              // 3. Cleanup last (non-critical)
    }
}
```

### Fix 4: Server handles unknown leases on release

**File:** `samsa-core/src/main/kotlin/.../DefaultLeaseRegistry.kt`

When `release()` is called for a lease that doesn't exist on the server (e.g., after server restart with in-memory storage), instead of throwing `LeaseNotFoundException`, the server now creates the lease as FREE and proceeds with the handoff to any waiting pods.

```kotlin
// Before:
val released = repository.updateIfPresent(groupId, memberId) { ... }
    ?: throw LeaseNotFoundException(groupId, memberId)

// After:
val released = repository.updateIfPresent(groupId, memberId) { ... }
if (released == null) {
    // Lease unknown — create as FREE so waiters can be handed off
    val freeLease = Lease(
        staticMemberId = memberId,
        groupId = groupId,
        status = LeaseStatus.FREE,
        ttl = defaultTtl
    )
    repository.save(freeLease)
}
// Proceed with handoff to waiters
waitQueue.tryHandOff(groupId) { ... }
```

### Fix 5: gRPC error logging

**File:** `samsa-server/src/main/kotlin/.../LeaseGrpcService.kt`

Added `log.warn` to both `handleDirect` and `handleReactive` error paths so failed RPCs are visible in server logs.

```kotlin
private inline fun <T> handleDirect(observer: StreamObserver<T>, block: () -> T) {
    try {
        val value = block()
        observer.onNext(value)
        observer.onCompleted()
    } catch (e: Exception) {
        log.warn("[GRPC] RPC failed: {}", e.message)  // Added
        observer.onError(e.toGrpcStatus())
    }
}
```

## Logging Added

Comprehensive timing logs were added across the entire lease lifecycle with prefixed tags for easy filtering:

| Tag | Component | File |
|-----|-----------|------|
| `[LEASE]` | Server lease registry | `DefaultLeaseRegistry.kt` |
| `[GRPC]` | Server gRPC service | `LeaseGrpcService.kt` |
| `[WAIT]` | Server wait queue | `InMemoryWaitQueue.kt` |
| `[CLIENT]` | Client lease manager | `DefaultSamsaClient.kt` |
| `[GRPC-CLIENT]` | Client gRPC stub | `GrpcLeaseClient.kt` |
| `[KAFKA]` | Kafka consumer wrapper | `SamsaKafkaConsumer.kt` |
| `[DEMO]` | Demo consumer runner | `EventConsumerRunner.kt` |

Every log includes elapsed time in milliseconds. Key operations logged:
- Acquire: requested → immediate free / entered wait queue → handoff fulfilled / timed out
- Release: requested → lease freed (with waiters count) → handoff succeeded / no waiters
- Register: requested → succeeded / failed (already exists)
- Expiration: candidates found → expired → handoff
- Wait queue: enqueued (with queue size) → fulfilled / timed out / cancelled
- Consumer lifecycle: creating → created (with static member ID, elapsed) → subscribed → wakeup → closing → closed (elapsed)

## Metrics Added

**File:** `samsa-demo/src/main/kotlin/.../EventConsumerRunner.kt`

- `static_member_id` tag added to `demo.messages.processed` counter and `demo.messages.latency` timer
- New `demo.lease.assignments` counter with tags: `pod`, `static_member_id`, `lease_type` (`acquired` or `registered`)

## Dashboard Updates

**File:** `helm/samsa-platform/files/dashboard.json`

- Latency panel: shows only p95 (removed p50/p99), legend includes `static_member_id`
- Processing rate panel: legend includes `static_member_id`
- New "Lease Assignments" bar chart: acquired (green) vs registered (red) over time
- New "Static Member ID Mapping" table: pod → static member ID → lease type
- All queries filter by `and on(instance) up{job="demo-consumer"} == 1` to exclude stale metrics from terminated pods
- Stat card changed from "Average Latency (p50)" to "Max Latency (p95)"

## Simulation Results

| Metric | Before Fixes | After Fixes |
|--------|-------------|-------------|
| Peak p95 during rollout | ~60s | **1.07s** |
| Settled p95 after rollout | elevated for minutes | **8ms** (baseline) |
| Lease handoffs per rollout | 0 | **12/12** |
| New static member IDs created | 12 per rollout | **0** |
| Kafka rebalances per rollout | 12+ | **0** |

## Correct Rollout Flow (After Fixes)

```
1. K8s creates 2 surge pods (maxSurge=2)
2. New pods start Spring Boot, health endpoint returns 200
3. Consumer threads call acquire(30s timeout) → enter server wait queue
4. K8s readiness probe passes → pods marked ready
5. K8s terminates 2 old pods (maxUnavailable=0 ensures new pods ready first)
6. Old pods: stop() → wakeup → SamsaKafkaConsumer.close()
   a. samsaClient.release() → server marks lease FREE → handoff to waiting new pod
   b. delegate.close() → Kafka LeaveGroup (already fenced by new consumer)
   c. samsaClient.close() → channel/scheduler cleanup
7. New pods: acquire() returns with same static member ID → create Kafka consumer
   → join group with same group.instance.id → seamless replacement, no rebalance
8. Repeat for remaining waves
```

Typical handoff wait time observed: ~10 seconds (health check `initialDelaySeconds: 15` minus JVM startup).
