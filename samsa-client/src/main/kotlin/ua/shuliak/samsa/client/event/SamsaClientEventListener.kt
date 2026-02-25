package ua.shuliak.samsa.client.event

import ua.shuliak.samsa.client.ClientLease

/**
 * Listener for Samsa client lifecycle events.
 *
 * All methods have default empty implementations so callers
 * can override only the events they care about.
 *
 * Java-friendly: regular interface with default methods.
 */
interface SamsaClientEventListener {

    /** Called when a lease is successfully acquired or registered on the server. */
    fun onLeaseAcquired(lease: ClientLease) {}

    /** Called when a lease is released (by explicit call or during close). */
    fun onLeaseReleased(groupId: String, staticMemberId: String) {}

    /** Called when the gRPC connection to the Samsa server is lost. */
    fun onConnectionLost() {}

    /** Called when the gRPC connection to the Samsa server is restored. */
    fun onConnectionRestored() {}
}
