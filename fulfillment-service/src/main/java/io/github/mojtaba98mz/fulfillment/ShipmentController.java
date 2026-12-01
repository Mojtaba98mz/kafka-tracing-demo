package io.github.mojtaba98mz.fulfillment;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class ShipmentController {

    private final ShipmentStore shipments;

    public ShipmentController(ShipmentStore shipments) {
        this.shipments = shipments;
    }

    @GetMapping("/shipments/{orderId}")
    public ResponseEntity<Shipment> shipment(@PathVariable String orderId) {
        return ResponseEntity.of(shipments.find(orderId));
    }
}
