package ua.shuliak.samsa.client

import java.time.Duration

/**
 * Internal configuration for [DefaultSamsaClient].
 */
internal data class SamsaClientConfig(
    val heartbeatInterval: Duration,
    val acquireTimeout: Duration? = null
)
