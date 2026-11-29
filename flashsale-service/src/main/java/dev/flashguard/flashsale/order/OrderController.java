package dev.flashguard.flashsale.order;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * Customer API. Authentication is out of scope for this service: X-User-Id stands in for the
 * identity an API gateway would inject after verifying the user's token.
 */
@RestController
@RequestMapping("/api")
public class OrderController {

    public record PurchaseRequest(@Min(1) int quantity) {}

    private final OrderService service;

    public OrderController(OrderService service) {
        this.service = service;
    }

    /** 201 = new reservation, 200 = replay of an earlier request with the same Idempotency-Key. */
    @PostMapping("/sales/{saleId}/purchase")
    public ResponseEntity<Order> purchase(@PathVariable long saleId,
                                          @RequestHeader("X-User-Id") String userId,
                                          @RequestHeader("Idempotency-Key") String idempotencyKey,
                                          @Valid @RequestBody PurchaseRequest req) {
        OrderService.PurchaseResult r = service.purchase(saleId, userId, req.quantity(), idempotencyKey);
        return ResponseEntity.status(r.replayed() ? HttpStatus.OK : HttpStatus.CREATED).body(r.order());
    }

    @GetMapping("/orders/{orderId}")
    public Order get(@PathVariable UUID orderId, @RequestHeader("X-User-Id") String userId) {
        return service.get(orderId, userId);
    }

    @PostMapping("/orders/{orderId}/pay")
    public Order pay(@PathVariable UUID orderId, @RequestHeader("X-User-Id") String userId) {
        return service.pay(orderId, userId);
    }
}
