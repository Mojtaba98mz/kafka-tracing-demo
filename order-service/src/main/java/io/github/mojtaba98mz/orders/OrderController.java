package io.github.mojtaba98mz.orders;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final FraudCheck fraudCheck;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper objectMapper;
    private final TraceAudit audit;
    private final String topic;

    public OrderController(FraudCheck fraudCheck, KafkaTemplate<String, String> kafka, ObjectMapper objectMapper,
                           TraceAudit audit, @Value("${demo.orders-topic}") String topic) {
        this.fraudCheck = fraudCheck;
        this.kafka = kafka;
        this.objectMapper = objectMapper;
        this.audit = audit;
        this.topic = topic;
    }

    /**
     * HTTP request (server span) -> async fraud check (child span, other thread) -> Kafka send (producer span,
     * {@code traceparent} header) -> fulfillment-service consumer (continues the same trace).
     */
    @PostMapping
    public PlaceOrderResponse place(@RequestBody PlaceOrderRequest request) throws Exception {
        String orderId = UUID.randomUUID().toString();
        audit.record(orderId, "order.received");

        if (!fraudCheck.approve(orderId, request).get(5, TimeUnit.SECONDS)) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "Order rejected by fraud check");
        }

        publish(new OrderPlacedEvent(orderId, request.customerId(), request.sku(), request.quantity()));
        audit.record(orderId, "order.published");
        return new PlaceOrderResponse(orderId, audit.currentTraceId());
    }

    @GetMapping("/{orderId}/trace")
    public List<TraceAudit.Step> trace(@PathVariable String orderId) {
        return audit.steps(orderId);
    }

    private void publish(OrderPlacedEvent event)
            throws JsonProcessingException, InterruptedException, ExecutionException, TimeoutException {
        kafka.send(topic, event.orderId(), objectMapper.writeValueAsString(event)).get(10, TimeUnit.SECONDS);
    }
}
