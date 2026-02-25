package ua.shuliak.samsa.client.exception

/**
 * Base exception for all Samsa client errors.
 */
open class SamsaClientException(
    message: String,
    cause: Throwable? = null
) : RuntimeException(message, cause)

/**
 * Thrown when the Samsa server is unreachable.
 */
class ServerUnavailableException(
    target: String,
    cause: Throwable? = null
) : SamsaClientException("Samsa server unavailable at $target", cause)
