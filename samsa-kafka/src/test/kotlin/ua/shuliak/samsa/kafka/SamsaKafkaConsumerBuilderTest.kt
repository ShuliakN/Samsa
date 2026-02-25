package ua.shuliak.samsa.kafka

import ua.shuliak.samsa.client.ClientLease
import ua.shuliak.samsa.client.SamsaClient
import java.util.Properties
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class SamsaKafkaConsumerBuilderTest {

    @Test
    fun `fails without samsaClient or samsaTarget`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .consumerProperties(validProps())
                .holderId("pod-1")
                .build()
        }
    }

    @Test
    fun `fails with both samsaClient and samsaTarget`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .samsaClient(FakeSamsaClient())
                .samsaTarget("localhost:6565")
                .consumerProperties(validProps())
                .holderId("pod-1")
                .build()
        }
    }

    @Test
    fun `fails without consumerProperties`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .samsaClient(FakeSamsaClient())
                .holderId("pod-1")
                .build()
        }
    }

    @Test
    fun `fails without group id in properties`() {
        val props = Properties().apply {
            setProperty("bootstrap.servers", "localhost:9092")
        }

        assertFailsWith<IllegalArgumentException> {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .samsaClient(FakeSamsaClient())
                .consumerProperties(props)
                .holderId("pod-1")
                .build()
        }
    }

    @Test
    fun `fails without holderId`() {
        assertFailsWith<IllegalArgumentException> {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .samsaClient(FakeSamsaClient())
                .consumerProperties(validProps())
                .build()
        }
    }

    @Test
    fun `uses explicit preferredMemberId when provided`() {
        val fakeSamsa = FakeSamsaClient()

        // This will fail at KafkaConsumer creation (no broker), but we
        // can verify the acquireOrRegister call through the fake
        try {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .samsaClient(fakeSamsa)
                .consumerProperties(validProps())
                .holderId("pod-1")
                .preferredMemberId("my-explicit-id")
                .build()
        } catch (_: Exception) {
            // KafkaConsumer creation may fail — that's OK for this test
        }

        assertEquals("my-explicit-id", fakeSamsa.lastPreferredMemberId)
    }

    @Test
    fun `auto-generates preferredMemberId when not provided`() {
        val fakeSamsa = FakeSamsaClient()

        try {
            SamsaKafkaConsumerBuilder.newBuilder<String, String>()
                .samsaClient(fakeSamsa)
                .consumerProperties(validProps())
                .holderId("pod-1")
                .build()
        } catch (_: Exception) {
            // KafkaConsumer creation may fail — that's OK for this test
        }

        assertEquals("my-group-pod-1", fakeSamsa.lastPreferredMemberId)
    }

    // --- Helpers ---

    private fun validProps(): Properties = Properties().apply {
        setProperty("bootstrap.servers", "localhost:9092")
        setProperty("group.id", "my-group")
        setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    }

    private class FakeSamsaClient : SamsaClient {
        var lastPreferredMemberId: String? = null

        override fun acquireOrRegister(groupId: String, holderId: String, preferredMemberId: String): ClientLease {
            lastPreferredMemberId = preferredMemberId
            return ClientLease(preferredMemberId, groupId, holderId, true)
        }

        override fun release(groupId: String) {}
        override fun getLease(groupId: String): ClientLease? = null
        override fun getActiveLeases(): List<ClientLease> = emptyList()
        override fun isConnected(): Boolean = true
        override fun close() {}
    }
}
