package dev.flashguard.flashsale;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.web.client.RestClient;

/** The HTTP contract: status codes and error codes a client can rely on. */
class ApiTest extends IntegrationTestBase {

    @LocalServerPort int port;
    RestClient http;

    @BeforeEach
    void client() {
        http = RestClient.builder().baseUrl("http://localhost:" + port)
                .defaultStatusHandler(HttpStatusCode::isError, (req, res) -> { }) // assert on errors, don't throw
                .build();
    }

    private long createSale(int stock) {
        Map<?, ?> sale = http.post().uri("/api/sales").header("X-Admin-Token", "admin-dev")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("sku", "API-" + System.nanoTime(), "name", "Earbuds", "priceCents", 199900,
                        "totalStock", stock, "perUserLimit", 1, "durationMinutes", 30))
                .retrieve().body(Map.class);
        return ((Number) sale.get("id")).longValue();
    }

    private org.springframework.http.ResponseEntity<Map> purchase(long saleId, String user, String key) {
        return http.post().uri("/api/sales/{id}/purchase", saleId)
                .header("X-User-Id", user).header("Idempotency-Key", key)
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("quantity", 1))
                .retrieve().toEntity(Map.class);
    }

    @Test
    void purchaseReplaySoldOutAndErrors() {
        long saleId = createSale(1);

        var created = purchase(saleId, "alice", "k-1");
        assertThat(created.getStatusCode().value()).isEqualTo(201);
        assertThat(created.getBody().get("status")).isEqualTo("RESERVED");

        var replay = purchase(saleId, "alice", "k-1");
        assertThat(replay.getStatusCode().value()).isEqualTo(200);
        assertThat(replay.getBody().get("id")).isEqualTo(created.getBody().get("id"));

        var soldOut = purchase(saleId, "bob", "k-2");
        assertThat(soldOut.getStatusCode().value()).isEqualTo(409);
        assertThat(soldOut.getBody().get("code")).isEqualTo("SOLD_OUT");

        var noKey = http.post().uri("/api/sales/{id}/purchase", saleId).header("X-User-Id", "carol")
                .contentType(MediaType.APPLICATION_JSON).body(Map.of("quantity", 1)).retrieve().toEntity(Map.class);
        assertThat(noKey.getStatusCode().value()).isEqualTo(400);

        var notMine = http.get().uri("/api/orders/{id}", created.getBody().get("id")).header("X-User-Id", "mallory")
                .retrieve().toEntity(Map.class);
        assertThat(notMine.getStatusCode().value()).isEqualTo(404);
    }

    @Test
    void adminEndpointsRequireTheToken() {
        var res = http.get().uri("/api/admin/business-health").header("X-Admin-Token", "wrong")
                .retrieve().toEntity(Map.class);
        assertThat(res.getStatusCode().value()).isEqualTo(401);
    }

    @Test
    void prometheusExposesBusinessMetrics() {
        long saleId = createSale(5);
        purchase(saleId, "metrics-user", "m-1");
        invariants.check(saleId);

        String metrics = http.get().uri("/actuator/prometheus").retrieve().body(String.class);

        assertThat(metrics).contains("flashsale_purchase_total").contains("flashsale_oversold_units")
                .contains("flashsale_business_healthy").contains("flashsale_outbox_lag_seconds");
    }
}
