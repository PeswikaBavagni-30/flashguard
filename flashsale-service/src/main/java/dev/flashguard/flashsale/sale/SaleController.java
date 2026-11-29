package dev.flashguard.flashsale.sale;

import dev.flashguard.flashsale.api.ApiException;
import dev.flashguard.flashsale.config.FlashSaleProperties;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/sales")
public class SaleController {

    public record CreateSaleRequest(
            @NotBlank String sku,
            @NotBlank String name,
            @Min(1) long priceCents,
            @Min(1) int totalStock,
            @Min(1) int perUserLimit,
            Instant startsAt,
            @Min(1) int durationMinutes) {}

    private final SaleService service;
    private final StockGate gate;
    private final FlashSaleProperties props;

    public SaleController(SaleService service, StockGate gate, FlashSaleProperties props) {
        this.service = service;
        this.gate = gate;
        this.props = props;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public Sale create(@RequestHeader("X-Admin-Token") String token, @Valid @RequestBody CreateSaleRequest req) {
        requireAdmin(token);
        return service.createSale(req.sku(), req.name(), req.priceCents(), req.totalStock(), req.perUserLimit(),
                req.startsAt() != null ? req.startsAt() : Instant.now(), Duration.ofMinutes(req.durationMinutes()));
    }

    @GetMapping("/{saleId}")
    public Map<String, Object> get(@PathVariable long saleId) {
        Sale sale = service.get(saleId);
        Inventory inv = service.inventory(saleId);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("sale", sale);
        out.put("active", sale.isActive(Instant.now()));
        out.put("available", inv.available());
        out.put("soldOut", inv.available() == 0);
        return out;
    }

    /** Admin view: authoritative counters next to the Redis gate's view of the same stock. */
    @GetMapping("/{saleId}/inventory")
    public Map<String, Object> inventory(@RequestHeader("X-Admin-Token") String token, @PathVariable long saleId) {
        requireAdmin(token);
        Inventory inv = service.inventory(saleId);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("inventory", inv);
        out.put("redisStock", gate.peek(saleId));
        return out;
    }

    /** Recovery: rebuild the gate's stock count from Postgres (e.g. after REDIS_BEHIND). */
    @PostMapping("/{saleId}/resync-gate")
    public Map<String, Object> resyncGate(@RequestHeader("X-Admin-Token") String token, @PathVariable long saleId) {
        requireAdmin(token);
        return service.resyncGate(saleId);
    }

    private void requireAdmin(String token) {
        boolean ok = MessageDigest.isEqual(
                String.valueOf(token).getBytes(StandardCharsets.UTF_8),
                props.adminToken().getBytes(StandardCharsets.UTF_8));
        if (!ok) throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "Invalid admin token");
    }
}
