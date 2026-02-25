package ua.shuliak.samsa.core.exception

open class SamsaCoreException(
    message: String,
    cause: Throwable? = null
) : RuntimeException(message, cause)
