package io.github.mojtaba98mz.fulfillment;

/**
 * @param traceId the trace this shipment was created under - the same one the order was placed under,
 *                which is the point of this demo
 */
public record Shipment(String orderId, String sku, int quantity, String traceId, String thread) {
}
