package ua.shuliak.samsa.core.event

fun interface LeaseEventListener {
    fun onEvent(event: LeaseEvent)
}
