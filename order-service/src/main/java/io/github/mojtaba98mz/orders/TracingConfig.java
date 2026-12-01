package io.github.mojtaba98mz.orders;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.support.ContextPropagatingTaskDecorator;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

@Configuration
class TracingConfig {

    /**
     * Without this, work handed to {@code @Async} starts on a thread with no tracing context and shows up as a
     * separate, orphaned trace. Spring Boot applies a single {@code TaskDecorator} bean to its task executor,
     * which then copies the current trace context (and MDC) onto the worker thread.
     */
    @Bean
    ContextPropagatingTaskDecorator contextPropagatingTaskDecorator() {
        return new ContextPropagatingTaskDecorator();
    }

    /**
     * Observation switched on explicitly on the template: it creates a producer span for every send and writes the
     * W3C {@code traceparent} header onto the record, which is what lets the consumer continue the trace.
     */
    @Bean
    KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
        template.setObservationEnabled(true);
        return template;
    }

    @Bean
    NewTopic ordersTopic(@Value("${demo.orders-topic}") String topic) {
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }
}
