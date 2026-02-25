# SAMSA

**Static Member ID Registry System**
**System Requirements Specification**
**Version 1.0 — January 2026**

---

## 1. Executive Summary

Samsa is a centralized Static Group ID Registry system designed to eliminate Kafka consumer group rebalances during rolling deployments, canary releases, and infrastructure optimization events. By managing static member IDs externally, Samsa enables zero-rebalance deployments while maintaining full compatibility with existing Kafka infrastructure.

The system addresses a critical operational pain point: Kafka consumer group rebalances during deployments cause processing pauses, consumer lag spikes, and unpredictable partition reassignment. Samsa solves this by pre-allocating and leasing static member IDs, allowing new service instances to inherit existing IDs rather than triggering new member joins.

## 2. Problem Statement

### 2.1 Current Challenges

When a Kafka consumer group undergoes changes (new members joining, existing members leaving), Kafka triggers a rebalance. During rebalance, all consumers in the group stop processing, partitions are reassigned, and processing resumes. This causes several problems:

- Processing pauses across all consumers during rebalance
- Consumer lag spikes as messages accumulate during pause
- Unpredictable partition reassignment disrupts stateful processing
- Rolling deployments trigger multiple consecutive rebalances
- Canary releases cause rebalances when new instances join

### 2.2 Static Membership Solution

Kafka 2.3+ introduced static group membership via `group.instance.id`. When a consumer rejoins with the same static ID before session timeout, Kafka recognizes it as the same member and avoids rebalance. However, managing these static IDs across deployments requires external coordination, which is what Samsa provides.

## 3. System Overview

### 3.1 Core Concept

Samsa acts as a centralized registry that manages pools of static member IDs. Services request IDs from Samsa when starting consumers, and Samsa either provides an existing free ID or creates a new one. When services shut down, they release their IDs back to the pool for reuse.

### 3.2 Deployment Flow

During a rolling deployment:

1. New pod starts and becomes healthy
2. New pod requests a static ID from Samsa
3. Old pod completes shutdown and releases ID (after consumer termination)
4. Samsa provides the releasing ID to the new pod
5. New pod joins Kafka with the same static ID
6. Kafka sees same member rejoining, no rebalance triggered

In case when on ID request there will be no subsequent old pod termination, then new pod should generate a new ID and register it in Samsa (e.g. first time service deployment or upscale).

### 3.3 Module Architecture

Samsa is organized into 5 modules:

| Module | Description |
|---|---|
| `samsa-core` | Domain model, interfaces, and core logic (no Kafka/reactive dependencies) |
| `samsa-proto` | gRPC/Protocol Buffer definitions for wire protocol |
| `samsa-server` | gRPC server implementation with reactive handlers |
| `samsa-client` | Callback-based client library (Java-friendly, no coroutines in public API) |
| `samsa-kafka` | Kafka consumer integration with automatic static membership |

## 4. Functional Requirements

### 4.2 Static ID Management

#### 4.2.1 Acquire ID

The system shall provide an acquire operation with the following behavior:

- If free IDs exist, return one immediately
- If no IDs available, wait in queue till timeout

#### 4.2.2 Release ID

The system shall provide release operations:

- **Release:** Immediately transition to FREE state
- Only the current lease holder can release

#### 4.2.3 Heartbeat

The system shall maintain lease validity through heartbeats:

- Client sends periodic heartbeat to extend lease
- Server tracks last heartbeat timestamp
- Lease expires if no heartbeat received within TTL
- Expired leases transition to FREE state automatically

### 4.3 ID Status Lifecycle

Static IDs transition through the following states:

| Status | Description | Transitions To |
|---|---|---|
| `FREE` | ID available for acquisition | `LEASED` (on acquire) |
| `LEASED` | ID actively held by a lease holder | `FREE` (on release/expiry) |

### 4.4 Wait Queue

When no IDs are available and client chooses to wait:

- Client joins FIFO wait queue for the group
- When ID becomes available, first waiter is notified
- Client can cancel wait at any time
- Wait timeout configurable per request

## 5. Client Requirements

### 5.1 Callback-Based Client (samsa-client)

The core client library shall provide a Java-friendly API. Client should be able to handle multiple leases (in case one instance manages more than 1 consumer).

#### 5.1.2 Event Listeners

Clients can register listeners for the following events:

- **onLeaseAcquired:** Called when a lease is successfully acquired
- **onLeaseReleased:** Called when lease is released
- **onConnectionLost:** Called when connection to Samsa is lost
- **onConnectionRestored:** Called when connection is restored

### 5.3 Fallback Behavior

When Samsa is unavailable:

- **On startup:** Log warning, start consumer with desired static ID, on recovery register lease
- **After lease acquired:** Continue using acquired ID, retry Samsa connection
- **On Samsa recovery:** Re-register lease with preferred ID

## 6. Non-Functional Requirements

### 6.1 Performance

- Acquire latency: < 50ms p99 for available IDs
- Heartbeat latency: < 10ms p99
- Support for 1000+ concurrent leases per server instance
- Memory efficient: O(n) memory where n = total IDs across all groups

### 6.2 Reliability

- Automatic lease expiration on missed heartbeats
- Graceful degradation when server unavailable
- No data loss on transient network failures

### 6.3 Scalability

- Start with single-instance, in-memory implementation
- Stateless server design (state reconstructable from leases)
- Support for per-environment deployment

### 6.5 Compatibility

- Kafka 2.3+ (static membership support)
- JDK 17+
- Kotlin 1.9+
- gRPC for communication protocol
- Java-friendly API (no Kotlin-specific types in public API)

## 9. Use Cases

### 9.1 Rolling Deployment

Primary use case: Zero-rebalance rolling deployments in Kubernetes.

1. Deployment starts, new pod created
2. New pod health check passes
3. Old pod releases ID and terminates
4. New pod acquires static ID from Samsa (gets FREE ID from old pod)
5. New pod joins Kafka consumer group with acquired ID
6. Kafka recognizes same member, no rebalance

### 9.2 Canary Release

Canary instances can acquire IDs without triggering rebalance:

- If canary replaces existing instance, inherits its ID
- If canary adds capacity, creates new ID (one-time rebalance)

### 9.3 Horizontal Scaling

Scale-up creates new IDs, scale-down returns IDs to pool:

- **Scale up:** New instances create new IDs (triggers rebalance once)
- **Scale down:** Terminating instances release IDs
- Subsequent deployments reuse existing IDs (no rebalance)

### 9.4 Disaster Recovery

When entire consumer group fails and restarts:

- Samsa detects missed heartbeats, expires all leases (if new instances are taken too long to become healthy)
- New instances acquire IDs
- Partition assignment may change (unavoidable after full failure)

## 10. Design Decisions

### 10.1 Heartbeat Direction

**Decision:** Client sends heartbeats to server (not server pinging clients).

**Rationale:** Simpler implementation, no need for clients to expose endpoints, follows established patterns (etcd, Consul, Zookeeper).

### 10.2 Storage

**Decision:** In-memory storage for initial implementation.

**Rationale:** Simpler implementation, sufficient for most use cases, state can be reconstructed from client re-registrations after restart.

### 10.3 Client Architecture

**Decision:** Callback-based core with separate reactive wrapper.

**Rationale:** Java compatibility, no forced reactive dependency, users choose their preferred programming model.

### 10.4 ID Pool Growth

**Decision:** ID pool grows on demand (lazy creation).

**Rationale:** No need to pre-size pools, handles dynamic scaling naturally, unused IDs are avoided.

## 12. Glossary

| Term | Definition |
|---|---|
| Static Membership | Kafka feature (2.3+) where consumers with `group.instance.id` rejoin without triggering rebalance |
| Static ID | The `group.instance.id` value managed by Samsa |
| Lease | Time-limited exclusive access to a static ID |
| Holder ID | Unique identifier for a client instance (e.g., pod name) |
| Group ID | Kafka consumer group identifier |
| TTL | Time-to-live for a lease before expiration |
| Heartbeat | Periodic signal from client to server to maintain lease |
| Rebalance | Kafka's partition reassignment process |
