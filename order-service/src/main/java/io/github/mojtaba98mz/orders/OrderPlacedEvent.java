package io.github.mojtaba98mz.orders;

/** Contract of the {@code orders.placed} topic. Each service owns its own copy of it. */
public record OrderPlacedEvent(String orderId, String customerId, String sku, int quantity) {
}
