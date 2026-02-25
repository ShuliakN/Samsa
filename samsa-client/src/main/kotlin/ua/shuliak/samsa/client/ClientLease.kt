package ua.shuliak.samsa.client

/**
 * Represents a lease held by this client.
 *
 * Java-friendly: all fields are plain types, no Kotlin value classes.
 *
 * @property staticMemberId the Kafka static member ID managed by this lease
 * @property groupId the Kafka consumer group this lease belongs to
 * @property holderId the unique identifier for the client instance holding this lease
 * @property connected true if the lease is backed by the Samsa server, false if it is a local fallback
 */
data class ClientLease(
    val staticMemberId: String,
    val groupId: String,
    val holderId: String,
    val connected: Boolean
)
