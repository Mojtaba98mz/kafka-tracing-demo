package io.github.mojtaba98mz.orders;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Records which trace and which thread each processing step ran on. Exposed over HTTP for the demo and used by the
 * tests to prove that the trace survives every hop. The log line carries the trace id too (Spring Boot adds it to
 * the log pattern automatically), which is how you would correlate this in production.
 */
@Component
public class TraceAudit {

    private static final Logger log = LoggerFactory.getLogger(TraceAudit.class);

    private final Tracer tracer;
    private final Map<String, List<Step>> stepsByOrder = new ConcurrentHashMap<>();

    public TraceAudit(Tracer tracer) {
        this.tracer = tracer;
    }

    public void record(String orderId, String step) {
        Step recorded = new Step(step, currentTraceId(), Thread.currentThread().getName());
        stepsByOrder.computeIfAbsent(orderId, id -> new CopyOnWriteArrayList<>()).add(recorded);
        log.info("order {}: {} on thread {}", orderId, step, recorded.thread());
    }

    public List<Step> steps(String orderId) {
        return List.copyOf(stepsByOrder.getOrDefault(orderId, List.of()));
    }

    public String currentTraceId() {
        Span span = tracer.currentSpan();
        return span == null ? null : span.context().traceId();
    }

    public record Step(String name, String traceId, String thread) {
    }
}
