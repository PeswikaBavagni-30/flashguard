package dev.flashguard.flashsale.payment;

import dev.flashguard.flashsale.api.ApiException;
import dev.flashguard.flashsale.config.FlashSaleProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Chaos benchmark hook: degrade the (simulated) payment provider at runtime, as a real provider outage
 * would. Returns 404 unless {@code flashsale.chaos.enabled=true}; admin token required.
 */
@RestController
@RequestMapping("/api/admin/chaos")
public class ChaosController {

    private final SimulatedPaymentGateway gateway;
    private final FlashSaleProperties props;

    public ChaosController(SimulatedPaymentGateway gateway, FlashSaleProperties props) {
        this.gateway = gateway;
        this.props = props;
    }

    @PostMapping("/payment")
    public Map<String, Object> payment(@RequestHeader("X-Admin-Token") String token,
                                       @RequestParam long latencyMs, @RequestParam double failureRate) {
        if (!props.chaos().enabled()) throw ApiException.notFound("chaos");
        if (!MessageDigest.isEqual(token.getBytes(StandardCharsets.UTF_8), props.adminToken().getBytes(StandardCharsets.UTF_8))) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "Invalid admin token");
        }
        if (latencyMs < 0 || latencyMs > 60_000 || failureRate < 0 || failureRate > 1) {
            throw new IllegalArgumentException("latencyMs must be 0..60000 and failureRate 0..1");
        }
        gateway.configure(Duration.ofMillis(latencyMs), failureRate);
        return Map.of("latencyMs", latencyMs, "failureRate", failureRate);
    }
}
