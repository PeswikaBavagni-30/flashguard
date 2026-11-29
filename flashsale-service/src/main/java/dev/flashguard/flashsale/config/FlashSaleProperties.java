package dev.flashguard.flashsale.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "flashsale")
public record FlashSaleProperties(
        String adminToken,
        Duration reservationTtl,
        String kafkaTopic,
        Payment payment,
        Jobs jobs) {

    public record Payment(Duration latency, double failureRate) {}

    public record Jobs(Duration outboxRelayInterval, Duration expiryInterval, Duration invariantInterval) {}
}
