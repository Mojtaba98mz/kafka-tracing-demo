# kafka-tracing-demo

[![CI](https://github.com/Mojtaba98mz/kafka-tracing-demo/actions/workflows/ci.yml/badge.svg)](https://github.com/Mojtaba98mz/kafka-tracing-demo/actions/workflows/ci.yml)

**One trace from the HTTP request to the Kafka consumer in another service** — including the hop through an
async thread pool, which is where most tracing setups silently break.

Java 21 · Spring Boot 3.5 · Micrometer Tracing · OpenTelemetry (OTLP) · Kafka · Jaeger · Testcontainers

> In production I set this up across HTTP filters, async executors and Kafka headers so that a failed transaction
> could be followed end to end instead of grepping three services' logs by timestamp.

## The path of one order

```mermaid
sequenceDiagram
    participant C as Client
    participant O as order-service
    participant E as async executor
    participant K as Kafka
    participant F as fulfillment-service
    C->>O: POST /orders  (server span starts trace T)
    O->>E: @Async fraud check  (child span, other thread, still T)
    E-->>O: approved
    O->>K: send orders.placed  (producer span, header traceparent: 00-T-...)
    K->>F: record  (consumer span continues T)
    F->>F: warehouse.reserve  (child span, still T)
```

In Jaeger this shows up as a single trace across both services (span names abbreviated):

```
POST /orders                          order-service
├── fraud.check                       order-service   (other thread)
└── orders.placed send                order-service
    └── orders.placed receive         fulfillment-service
        └── warehouse.reserve         fulfillment-service
```

Every log line on the way carries the same trace id, so logs and traces join up.

## Where context gets lost, and the fix

| Hop | What breaks without help | Fix here |
|---|---|---|
| HTTP in | — | Spring Boot's server observation |
| Thread pool / `@Async` | The worker thread has no trace context → an orphaned new trace | `ContextPropagatingTaskDecorator` bean, applied by Boot to its executor |
| Kafka producer | No header written → consumer starts a new trace | `KafkaTemplate.setObservationEnabled(true)` writes W3C `traceparent` |
| Kafka consumer | Header ignored | `spring.kafka.listener.observation-enabled=true` continues the trace |
| Custom work | Invisible inside a span | `Observation.createNotStarted(...).observe(...)` for named child spans |

All of this is configuration and two beans — no tracing code in the business logic beyond naming the spans
that matter.

## Tests

| Module | Test | Proves |
|---|---|---|
| order-service | `oneTraceSpansTheRequestTheAsyncStepAndTheKafkaRecord` | Same trace id on the request thread and the async thread (which differ), and in the record's `traceparent` header |
| fulfillment-service | `consumerContinuesTheTraceFromTheTraceparentHeader` | A record with only a `traceparent` header is processed under that exact trace id |

The fulfillment test uses a plain Kafka producer with no tracing at all — the header is the only link,
which is exactly the contract between two independently deployed services.

One trap worth knowing: Spring Boot switches trace propagation off in `@SpringBootTest` by default, so the IDs
look fine in logs while no `traceparent` header is ever written. Both tests opt back in with
`@AutoConfigureObservability(metrics = false)`.

## Running it

```bash
mvn verify                                   # both modules, Docker required

docker compose up -d                         # Kafka + Jaeger
mvn -pl order-service spring-boot:run        # :8081
mvn -pl fulfillment-service spring-boot:run  # :8082

curl -X POST localhost:8081/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"cust-1","sku":"GOLD-BAR-10G","quantity":2}'
# {"orderId":"...","traceId":"..."}  → open http://localhost:16686/trace/<traceId>
```

## Layout

```
order-service/         HTTP API, async fraud check, Kafka producer
fulfillment-service/   Kafka consumer, shipment store
```

Each service owns its own copy of the `OrderPlacedEvent` contract, as two independently deployed services would.

---

**Mojtaba Zamandi** — Senior Java Backend Engineer · [LinkedIn](https://www.linkedin.com/in/mojtaba-zamandi)
