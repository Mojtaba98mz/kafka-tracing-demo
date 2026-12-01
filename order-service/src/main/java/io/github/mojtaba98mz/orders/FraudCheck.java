package io.github.mojtaba98mz.orders;

import java.util.concurrent.CompletableFuture;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

/** Runs on the async executor, i.e. on a different thread than the HTTP request. */
@Component
public class FraudCheck {

    private final ObservationRegistry observations;
    private final TraceAudit audit;

    public FraudCheck(ObservationRegistry observations, TraceAudit audit) {
        this.observations = observations;
        this.audit = audit;
    }

    @Async
    public CompletableFuture<Boolean> approve(String orderId, PlaceOrderRequest request) {
        // An Observation becomes a child span of whatever trace context is current on this thread -
        // which, thanks to the task decorator, is the HTTP request's.
        boolean approved = Observation.createNotStarted("fraud.check", observations)
                .lowCardinalityKeyValue("rule", "quantity-limit")
                .observe(() -> {
                    audit.record(orderId, "fraud.check");
                    return request.quantity() > 0 && request.quantity() <= 100;
                });
        return CompletableFuture.completedFuture(approved);
    }
}
