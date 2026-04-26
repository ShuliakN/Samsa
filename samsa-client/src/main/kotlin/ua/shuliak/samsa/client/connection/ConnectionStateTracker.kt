package ua.shuliak.samsa.client.connection

import io.grpc.ConnectivityState
import io.grpc.ManagedChannel
import org.slf4j.LoggerFactory
import ua.shuliak.samsa.client.event.SamsaClientEventListener
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Monitors gRPC channel connectivity and fires lifecycle events.
 *
 * Uses [ManagedChannel.notifyWhenStateChanged] for non-blocking,
 * callback-based connectivity monitoring.
 *
 * When the channel transitions to [ConnectivityState.READY], fires
 * [SamsaClientEventListener.onConnectionRestored] and invokes [onReconnected]
 * to trigger re-registration of fallback leases.
 */
internal class ConnectionStateTracker(
    private val channel: ManagedChannel,
    private val listener: SamsaClientEventListener?,
    private val onReconnected: () -> Unit
) {

    private val log = LoggerFactory.getLogger(ConnectionStateTracker::class.java)
    private val connected = AtomicBoolean(false)
    private val everConnected = AtomicBoolean(false)

    fun start() {
        subscribeToStateChanges(channel.getState(true))
    }

    fun isConnected(): Boolean = connected.get()

    private fun subscribeToStateChanges(currentState: ConnectivityState) {
        channel.notifyWhenStateChanged(currentState) {
            val newState = channel.getState(false)
            handleStateChange(newState)
            if (newState != ConnectivityState.SHUTDOWN) {
                subscribeToStateChanges(newState)
            }
        }
    }

    private fun handleStateChange(newState: ConnectivityState) {
        when (newState) {
            ConnectivityState.READY -> {
                if (connected.compareAndSet(false, true)) {
                    if (everConnected.compareAndSet(false, true)) {
                        log.info("Connection to Samsa server established")
                    } else {
                        log.info("Connection to Samsa server restored")
                        safeNotify { listener?.onConnectionRestored() }
                        onReconnected()
                    }
                }
            }
            ConnectivityState.TRANSIENT_FAILURE, ConnectivityState.SHUTDOWN -> {
                if (connected.compareAndSet(true, false)) {
                    log.warn("Connection to Samsa server lost (state: {})", newState)
                    safeNotify { listener?.onConnectionLost() }
                }
            }
            else -> { /* IDLE, CONNECTING — no event */ }
        }
    }

    private fun safeNotify(block: () -> Unit) {
        try {
            block()
        } catch (e: Exception) {
            log.error("Error in event listener callback", e)
        }
    }
}
