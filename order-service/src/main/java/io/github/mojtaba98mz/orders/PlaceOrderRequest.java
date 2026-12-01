package io.github.mojtaba98mz.orders;

public record PlaceOrderRequest(String customerId, String sku, int quantity) {
}
