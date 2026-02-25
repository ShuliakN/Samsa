package ua.shuliak.samsa.server.adapter

import ua.shuliak.samsa.core.port.TimeProvider
import java.time.Instant

class SystemTimeProvider : TimeProvider {
    override fun now(): Instant = Instant.now()
}
