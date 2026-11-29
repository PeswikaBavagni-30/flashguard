package dev.flashguard.flashsale.invariant;

import dev.flashguard.flashsale.api.ApiException;
import dev.flashguard.flashsale.config.FlashSaleProperties;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collection;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/admin/business-health")
public class BusinessHealthController {

    private final InvariantChecker checker;
    private final FlashSaleProperties props;

    public BusinessHealthController(InvariantChecker checker, FlashSaleProperties props) {
        this.checker = checker;
        this.props = props;
    }

    @GetMapping
    public Collection<BusinessHealthReport> all(@RequestHeader("X-Admin-Token") String token) {
        requireAdmin(token);
        return checker.reports();
    }

    /** Runs the checks now (instead of waiting for the next scheduled run). */
    @PostMapping("/{saleId}/check")
    public BusinessHealthReport checkNow(@RequestHeader("X-Admin-Token") String token, @PathVariable long saleId) {
        requireAdmin(token);
        return checker.check(saleId);
    }

    private void requireAdmin(String token) {
        if (!MessageDigest.isEqual(String.valueOf(token).getBytes(StandardCharsets.UTF_8),
                props.adminToken().getBytes(StandardCharsets.UTF_8))) {
            throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "Invalid admin token");
        }
    }
}
