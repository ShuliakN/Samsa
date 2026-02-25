package ua.shuliak.samsa.client

import io.grpc.inprocess.InProcessChannelBuilder
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull

class SamsaClientBuilderTest {

    @Test
    fun `build succeeds with target`() {
        val client = SamsaClientBuilder.newBuilder()
            .target("localhost:6565")
            .build()

        assertNotNull(client)
        client.close()
    }

    @Test
    fun `build succeeds with channel`() {
        val channel = InProcessChannelBuilder.forName("test").directExecutor().build()

        val client = SamsaClientBuilder.newBuilder()
            .channel(channel)
            .build()

        assertNotNull(client)
        client.close()
        channel.shutdownNow()
    }

    @Test
    fun `build fails without target or channel`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaClientBuilder.newBuilder().build()
        }
    }

    @Test
    fun `build fails with both target and channel`() {
        val channel = InProcessChannelBuilder.forName("test").directExecutor().build()
        try {
            assertFailsWith<IllegalArgumentException> {
                SamsaClientBuilder.newBuilder()
                    .target("localhost:6565")
                    .channel(channel)
                    .build()
            }
        } finally {
            channel.shutdownNow()
        }
    }

    @Test
    fun `build fails with zero heartbeat interval`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaClientBuilder.newBuilder()
                .target("localhost:6565")
                .heartbeatInterval(Duration.ZERO)
                .build()
        }
    }

    @Test
    fun `build fails with negative heartbeat interval`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaClientBuilder.newBuilder()
                .target("localhost:6565")
                .heartbeatInterval(Duration.ofSeconds(-1))
                .build()
        }
    }
}
