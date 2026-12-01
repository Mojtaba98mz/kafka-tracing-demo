package io.github.mojtaba98mz.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;

// Spring Boot turns trace propagation off in tests by default; this test is about exactly that, so turn it on.
@AutoConfigureObservability(metrics = false)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "management.otlp.tracing.export.enabled=false")
class OrderTracingIntegrationTest {

    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.0");

    static {
        KAFKA.start();
    }

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private TraceAudit audit;

    @Test
    void oneTraceSpansTheRequestTheAsyncStepAndTheKafkaRecord() {
        PlaceOrderResponse response = rest.postForObject("/orders",
                new PlaceOrderRequest("cust-1", "GOLD-BAR-10G", 2), PlaceOrderResponse.class);

        assertThat(response.traceId()).matches("[0-9a-f]{32}");

        // Same trace on every step, although the fraud check ran on a different thread.
        List<TraceAudit.Step> steps = audit.steps(response.orderId());
        assertThat(steps).extracting(TraceAudit.Step::name)
                .containsExactly("order.received", "fraud.check", "order.published");
        assertThat(steps).extracting(TraceAudit.Step::traceId).containsOnly(response.traceId());
        assertThat(steps.get(1).thread()).isNotEqualTo(steps.get(0).thread());

        // The Kafka record carries the trace to the next service in a W3C traceparent header.
        ConsumerRecord<String, String> record = consume(response.orderId());
        Header traceparent = record.headers().lastHeader("traceparent");
        assertThat(traceparent)
                .as("traceparent header; record headers were %s",
                        java.util.Arrays.stream(record.headers().toArray()).map(Header::key).toList())
                .isNotNull();
        assertThat(new String(traceparent.value(), StandardCharsets.UTF_8))
                .startsWith("00-" + response.traceId() + "-");
    }

    private ConsumerRecord<String, String> consume(String orderId) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> found = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config)) {
            consumer.subscribe(List.of("orders.placed"));
            await().atMost(Duration.ofSeconds(30)).until(() -> {
                consumer.poll(Duration.ofMillis(250)).forEach(r -> {
                    if (orderId.equals(r.key())) {
                        found.add(r);
                    }
                });
                return !found.isEmpty();
            });
        }
        return found.get(0);
    }
}
