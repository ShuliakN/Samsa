package ua.shuliak.samsa.kafka

/**
 * Generates a default preferred static member ID when none is explicitly provided.
 *
 * Format: `{groupId}-{holderId}` — deterministic, readable, and unique per holder.
 */
internal object MemberIdGenerator {

    fun generate(groupId: String, holderId: String): String =
        "$groupId-$holderId"
}
