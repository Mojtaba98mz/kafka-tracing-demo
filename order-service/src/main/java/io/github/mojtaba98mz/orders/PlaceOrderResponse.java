package io.github.mojtaba98mz.orders;

/** @param traceId returned so a client or support engineer can look the request up in Jaeger directly */
public record PlaceOrderResponse(String orderId, String traceId) {
}
