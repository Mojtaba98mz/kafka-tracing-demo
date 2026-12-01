package io.github.mojtaba98mz.fulfillment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.kafka.KafkaContainer;

// Spring Boot turns trace propagation off in tests by default; this test is about exactly that, so turn it on.
@AutoConfigureObservability(metrics = false)
@SpringBootTest(properties = "management.otlp.tracing.export.enabled=false")
class TraceContinuationIntegrationTest {

    // A trace id as order-service would have produced it
    private static final String UPSTREAM_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
    private static final String TRACEPARENT = "00-" + UPSTREAM_TRACE_ID + "-00f067aa0ba902b7-01";

    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.0");

    static {
        KAFKA.start();
    }

    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private ShipmentStore shipments;

    @Test
    void consumerContinuesTheTraceFromTheTraceparentHeader() throws Exception {
        String orderId = UUID.randomUUID().toString();
        String payload = """
                {"orderId":"%s","customerId":"cust-1","sku":"GOLD-BAR-10G","quantity":2}
                """.formatted(orderId);

        // A plain producer, no tracing on this side: the only link between the services is the header.
        Map<String, Object> config = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(config)) {
            ProducerRecord<String, String> record = new ProducerRecord<>("orders.placed", orderId, payload);
            record.headers().add("traceparent", TRACEPARENT.getBytes(StandardCharsets.UTF_8));
            producer.send(record).get(10, TimeUnit.SECONDS);
        }

        await().atMost(Duration.ofSeconds(30)).until(() -> shipments.find(orderId).isPresent());
        assertThat(shipments.find(orderId).orElseThrow().traceId()).isEqualTo(UPSTREAM_TRACE_ID);
    }
}
