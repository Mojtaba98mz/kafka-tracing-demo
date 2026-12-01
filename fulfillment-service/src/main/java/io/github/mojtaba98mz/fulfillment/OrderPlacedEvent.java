package io.github.mojtaba98mz.fulfillment;

/** This service's copy of the {@code orders.placed} contract. */
public record OrderPlacedEvent(String orderId, String customerId, String sku, int quantity) {
}
