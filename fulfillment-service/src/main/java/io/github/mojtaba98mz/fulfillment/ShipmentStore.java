package io.github.mojtaba98mz.fulfillment;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class ShipmentStore {

    private static final Logger log = LoggerFactory.getLogger(ShipmentStore.class);

    private final Tracer tracer;
    private final Map<String, Shipment> shipments = new ConcurrentHashMap<>();

    public ShipmentStore(Tracer tracer) {
        this.tracer = tracer;
    }

    public Shipment create(OrderPlacedEvent event) {
        Span span = tracer.currentSpan();
        Shipment shipment = new Shipment(event.orderId(), event.sku(), event.quantity(),
                span == null ? null : span.context().traceId(), Thread.currentThread().getName());
        shipments.put(event.orderId(), shipment);
        log.info("Reserved {} x {} for order {}", event.quantity(), event.sku(), event.orderId());
        return shipment;
    }

    public Optional<Shipment> find(String orderId) {
        return Optional.ofNullable(shipments.get(orderId));
    }
}
