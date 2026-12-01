package io.github.mojtaba98mz.fulfillment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * With {@code spring.kafka.listener.observation-enabled}, Spring Kafka reads the {@code traceparent} header before
 * this method runs and opens a consumer span as a child of the producer's span. Everything below - including the
 * nested "warehouse.reserve" span and every log line - belongs to the trace that started in order-service.
 */
@Component
class OrderPlacedListener {

    private final ShipmentStore shipments;
    private final ObservationRegistry observations;
    private final ObjectMapper objectMapper;

    OrderPlacedListener(ShipmentStore shipments, ObservationRegistry observations, ObjectMapper objectMapper) {
        this.shipments = shipments;
        this.observations = observations;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "${demo.orders-topic}")
    void onOrderPlaced(String payload) throws JsonProcessingException {
        OrderPlacedEvent event = objectMapper.readValue(payload, OrderPlacedEvent.class);
        Observation.createNotStarted("warehouse.reserve", observations)
                .lowCardinalityKeyValue("sku", event.sku())
                .observe(() -> shipments.create(event));
    }
}
