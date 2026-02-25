package ua.shuliak.samsa.kafka

import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.common.TopicPartition
import ua.shuliak.samsa.client.ClientLease
import ua.shuliak.samsa.client.SamsaClient
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SamsaKafkaConsumerTest {

    private val lease = ClientLease(
        staticMemberId = "member-1",
        groupId = "group-1",
        holderId = "holder-1",
        connected = true
    )

    @Test
    fun `staticMemberId returns lease member id`() {
        val consumer = createConsumer()

        assertEquals("member-1", consumer.staticMemberId)
    }

    @Test
    fun `groupId returns lease group id`() {
        val consumer = createConsumer()

        assertEquals("group-1", consumer.groupId)
    }

    @Test
    fun `isLeaseConnected returns lease connected state`() {
        val consumer = createConsumer()

        assertTrue(consumer.isLeaseConnected)
    }

    @Test
    fun `close releases lease and closes delegate`() {
        val fakeSamsa = FakeSamsaClient()
        val fakeDelegate = FakeConsumer()
        val consumer = SamsaKafkaConsumer(fakeSamsa, lease, fakeDelegate, ownsSamsaClient = false)

        consumer.close()

        assertTrue(fakeDelegate.closed)
        assertTrue(fakeSamsa.releasedGroups.contains("group-1"))
    }

    @Test
    fun `close with timeout releases lease and closes delegate`() {
        val fakeSamsa = FakeSamsaClient()
        val fakeDelegate = FakeConsumer()
        val consumer = SamsaKafkaConsumer(fakeSamsa, lease, fakeDelegate, ownsSamsaClient = false)

        consumer.close(Duration.ofSeconds(5))

        assertTrue(fakeDelegate.closedWithTimeout)
        assertTrue(fakeSamsa.releasedGroups.contains("group-1"))
    }

    @Test
    fun `close with ownsSamsaClient=true closes samsa client`() {
        val fakeSamsa = FakeSamsaClient()
        val fakeDelegate = FakeConsumer()
        val consumer = SamsaKafkaConsumer(fakeSamsa, lease, fakeDelegate, ownsSamsaClient = true)

        consumer.close()

        assertTrue(fakeSamsa.closed)
    }

    @Test
    fun `close with ownsSamsaClient=false does not close samsa client`() {
        val fakeSamsa = FakeSamsaClient()
        val fakeDelegate = FakeConsumer()
        val consumer = SamsaKafkaConsumer(fakeSamsa, lease, fakeDelegate, ownsSamsaClient = false)

        consumer.close()

        assertFalse(fakeSamsa.closed)
    }

    @Test
    fun `poll delegates to inner consumer`() {
        val fakeDelegate = FakeConsumer()
        val consumer = createConsumer(delegate = fakeDelegate)

        consumer.poll(Duration.ofMillis(100))

        assertTrue(fakeDelegate.polled)
    }

    // --- Helpers ---

    private fun createConsumer(
        samsa: SamsaClient = FakeSamsaClient(),
        delegate: Consumer<String, String> = FakeConsumer()
    ): SamsaKafkaConsumer<String, String> =
        SamsaKafkaConsumer(samsa, lease, delegate, ownsSamsaClient = false)

    // --- Test doubles ---

    private class FakeSamsaClient : SamsaClient {
        val releasedGroups = mutableListOf<String>()
        var closed = false

        override fun acquireOrRegister(groupId: String, holderId: String, preferredMemberId: String) =
            ClientLease(preferredMemberId, groupId, holderId, true)

        override fun release(groupId: String) { releasedGroups.add(groupId) }
        override fun getLease(groupId: String): ClientLease? = null
        override fun getActiveLeases(): List<ClientLease> = emptyList()
        override fun isConnected(): Boolean = true
        override fun close() { closed = true }
    }

    @Suppress("DEPRECATION")
    private class FakeConsumer : Consumer<String, String> {
        var closed = false
        var closedWithTimeout = false
        var polled = false

        override fun poll(timeout: Duration): ConsumerRecords<String, String> {
            polled = true
            return ConsumerRecords.empty()
        }

        override fun close() { closed = true }
        override fun close(timeout: Duration) { closedWithTimeout = true }

        // --- Remaining Consumer methods — no-op stubs ---
        override fun assignment() = emptySet<TopicPartition>()
        override fun subscription() = emptySet<String>()
        override fun subscribe(topics: MutableCollection<String>) {}
        override fun subscribe(topics: MutableCollection<String>, callback: org.apache.kafka.clients.consumer.ConsumerRebalanceListener) {}
        override fun assign(partitions: MutableCollection<TopicPartition>) {}
        override fun subscribe(pattern: java.util.regex.Pattern, callback: org.apache.kafka.clients.consumer.ConsumerRebalanceListener) {}
        override fun subscribe(pattern: java.util.regex.Pattern) {}
        override fun unsubscribe() {}
        override fun poll(timeout: Long): ConsumerRecords<String, String> = ConsumerRecords.empty()
        override fun commitSync() {}
        override fun commitSync(timeout: Duration) {}
        override fun commitSync(offsets: MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata>) {}
        override fun commitSync(offsets: MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata>, timeout: Duration) {}
        override fun commitAsync() {}
        override fun commitAsync(callback: org.apache.kafka.clients.consumer.OffsetCommitCallback?) {}
        override fun commitAsync(offsets: MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata>, callback: org.apache.kafka.clients.consumer.OffsetCommitCallback?) {}
        override fun seek(partition: TopicPartition, offset: Long) {}
        override fun seek(partition: TopicPartition, offsetAndMetadata: org.apache.kafka.clients.consumer.OffsetAndMetadata) {}
        override fun seekToBeginning(partitions: MutableCollection<TopicPartition>) {}
        override fun seekToEnd(partitions: MutableCollection<TopicPartition>) {}
        override fun position(partition: TopicPartition): Long = 0
        override fun position(partition: TopicPartition, timeout: Duration): Long = 0
        override fun committed(partitions: MutableSet<TopicPartition>): MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> = mutableMapOf()
        override fun committed(partitions: MutableSet<TopicPartition>, timeout: Duration): MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> = mutableMapOf()
        override fun metrics(): MutableMap<org.apache.kafka.common.MetricName, out org.apache.kafka.common.Metric> = mutableMapOf()
        override fun partitionsFor(topic: String): MutableList<org.apache.kafka.common.PartitionInfo> = mutableListOf()
        override fun partitionsFor(topic: String, timeout: Duration): MutableList<org.apache.kafka.common.PartitionInfo> = mutableListOf()
        override fun listTopics(): MutableMap<String, MutableList<org.apache.kafka.common.PartitionInfo>> = mutableMapOf()
        override fun listTopics(timeout: Duration): MutableMap<String, MutableList<org.apache.kafka.common.PartitionInfo>> = mutableMapOf()
        override fun paused(): MutableSet<TopicPartition> = mutableSetOf()
        override fun pause(partitions: MutableCollection<TopicPartition>) {}
        override fun resume(partitions: MutableCollection<TopicPartition>) {}
        override fun offsetsForTimes(timestampsToSearch: MutableMap<TopicPartition, Long>): MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp> = mutableMapOf()
        override fun offsetsForTimes(timestampsToSearch: MutableMap<TopicPartition, Long>, timeout: Duration): MutableMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndTimestamp> = mutableMapOf()
        override fun beginningOffsets(partitions: MutableCollection<TopicPartition>): MutableMap<TopicPartition, Long> = mutableMapOf()
        override fun beginningOffsets(partitions: MutableCollection<TopicPartition>, timeout: Duration): MutableMap<TopicPartition, Long> = mutableMapOf()
        override fun endOffsets(partitions: MutableCollection<TopicPartition>): MutableMap<TopicPartition, Long> = mutableMapOf()
        override fun endOffsets(partitions: MutableCollection<TopicPartition>, timeout: Duration): MutableMap<TopicPartition, Long> = mutableMapOf()
        override fun currentLag(topicPartition: TopicPartition) = java.util.OptionalLong.empty()
        override fun groupMetadata(): org.apache.kafka.clients.consumer.ConsumerGroupMetadata = org.apache.kafka.clients.consumer.ConsumerGroupMetadata("test")
        override fun enforceRebalance() {}
        override fun enforceRebalance(reason: String?) {}
        override fun wakeup() {}
        override fun committed(partition: TopicPartition): org.apache.kafka.clients.consumer.OffsetAndMetadata? = null
        override fun committed(partition: TopicPartition, timeout: Duration): org.apache.kafka.clients.consumer.OffsetAndMetadata? = null
        override fun clientInstanceId(timeout: Duration): org.apache.kafka.common.Uuid = org.apache.kafka.common.Uuid.ZERO_UUID
    }
}
