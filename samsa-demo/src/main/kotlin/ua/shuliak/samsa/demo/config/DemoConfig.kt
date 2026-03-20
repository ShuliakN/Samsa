package ua.shuliak.samsa.demo.config

import io.micrometer.core.instrument.MeterRegistry
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ua.shuliak.samsa.demo.consumer.EventConsumerRunner

@Configuration
class DemoConfig {

    @Bean
    fun eventConsumerRunner(
        meterRegistry: MeterRegistry,
        @Value("\${demo.kafka.bootstrap-servers}") bootstrapServers: String,
        @Value("\${demo.kafka.topic}") topic: String,
        @Value("\${demo.kafka.group-id}") groupId: String,
        @Value("\${demo.samsa.target}") samsaTarget: String,
        @Value("\${demo.pod-name}") podName: String
    ): EventConsumerRunner = EventConsumerRunner(
        meterRegistry = meterRegistry,
        bootstrapServers = bootstrapServers,
        topic = topic,
        groupId = groupId,
        samsaTarget = samsaTarget,
        podName = podName
    )
}
