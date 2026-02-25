package ua.shuliak.samsa.core.port

import java.time.Instant

fun interface TimeProvider {
    fun now(): Instant
}
