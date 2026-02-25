package ua.shuliak.samsa.client

import java.io.Closeable

/**
 * Client for the Samsa Static Member ID Registry.
 *
 * Thread-safe. Manages multiple leases (one per consumer group).
 * Sends automatic heartbeats and handles connection failures gracefully.
 */
interface SamsaClient : Closeable {

    /**
     * Acquire an existing free lease for the group, or register a new one
     * with [preferredMemberId] if none is available.
     *
     * On success, starts heartbeating automatically.
     *
     * If the server is unreachable, returns a fallback [ClientLease] with
     * [preferredMemberId] and [connected] = false. The client will
     * re-register the lease when connectivity is restored.
     *
     * @param groupId             Kafka consumer group ID
     * @param holderId            unique identifier for this client instance (e.g. pod name)
     * @param preferredMemberId   desired static member ID (used for register or fallback)
     * @return the acquired or fallback lease
     */
    fun acquireOrRegister(groupId: String, holderId: String, preferredMemberId: String): ClientLease

    /**
     * Release a lease for the given group.
     * Stops heartbeating for this lease.
     * No-op if no active lease exists for the group.
     */
    fun release(groupId: String)

    /**
     * Returns the current lease for the given group, or null if none is active.
     */
    fun getLease(groupId: String): ClientLease?

    /**
     * Returns all active leases managed by this client.
     */
    fun getActiveLeases(): List<ClientLease>

    /**
     * Returns true if the client currently has connectivity to the Samsa server.
     */
    fun isConnected(): Boolean

    /**
     * Releases all leases, stops heartbeats, and shuts down the gRPC channel.
     */
    override fun close()
}
