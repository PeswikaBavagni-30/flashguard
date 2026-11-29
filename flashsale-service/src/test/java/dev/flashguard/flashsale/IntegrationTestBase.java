package dev.flashguard.flashsale;

import dev.flashguard.flashsale.invariant.InvariantChecker;
import dev.flashguard.flashsale.order.OrderService;
import dev.flashguard.flashsale.payment.SimulatedPaymentGateway;
import dev.flashguard.flashsale.sale.Sale;
import dev.flashguard.flashsale.sale.SaleService;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Real Postgres and Redis in containers (Testcontainers) and a real in-JVM Kafka broker (KRaft).
 * One Spring context, and one set of containers, is shared by every test class.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"flashsale.payment.latency=0ms", "flashsale.payment.failure-rate=0",
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"})
@EmbeddedKafka(partitions = 3, topics = "flashsale.orders")
@AutoConfigureMetrics // metrics export (Prometheus) is off in tests unless requested
@Import(TestcontainersConfiguration.class)
public abstract class IntegrationTestBase {

    @Autowired protected SaleService saleService;
    @Autowired protected OrderService orderService;
    @Autowired protected InvariantChecker invariants;
    @Autowired protected SimulatedPaymentGateway paymentGateway;
    @Autowired protected JdbcTemplate jdbc;
    @Autowired protected StringRedisTemplate redis;

    @BeforeEach
    void resetPaymentProvider() {
        paymentGateway.configure(Duration.ZERO, 0.0);
    }

    protected Sale newSale(int stock, int perUserLimit) {
        String sku = "SKU-" + UUID.randomUUID().toString().substring(0, 8);
        return saleService.createSale(sku, "Test phone " + sku, 49_999_00L, stock, perUserLimit,
                Instant.now().minusSeconds(5), Duration.ofHours(1));
    }
}
