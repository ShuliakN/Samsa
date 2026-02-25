package ua.shuliak.samsa.kafka

import kotlin.test.Test
import kotlin.test.assertEquals

class MemberIdGeneratorTest {

    @Test
    fun `generates id in groupId-holderId format`() {
        val id = MemberIdGenerator.generate("my-group", "pod-1")

        assertEquals("my-group-pod-1", id)
    }

    @Test
    fun `handles dots and colons in identifiers`() {
        val id = MemberIdGenerator.generate("com.example.group", "host:8080")

        assertEquals("com.example.group-host:8080", id)
    }
}
