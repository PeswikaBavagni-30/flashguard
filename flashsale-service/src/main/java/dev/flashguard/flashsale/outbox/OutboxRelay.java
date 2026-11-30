package dev.flashguard.flashsale.outbox;

import dev.flashguard.flashsale.config.FlashSaleProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes outbox rows to Kafka (at-least-once). Rows are marked published only after the broker
 * acknowledged them; a crash in between means a re-send, which consumers deduplicate by event id.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH = 200;

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate tx;
    private final String topic;
    private final Counter published;
    private final Counter failures;
    private volatile double lagSeconds;

    public OutboxRelay(OutboxRepository outbox, KafkaTemplate<String, String> kafka, TransactionTemplate tx,
                       FlashSaleProperties props, MeterRegistry registry) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.tx = tx;
        this.topic = props.kafkaTopic();
        this.published = Counter.builder("flashsale_outbox_published_total").register(registry);
        this.failures = Counter.builder("flashsale_outbox_publish_failures_total").register(registry);
        Gauge.builder("flashsale_outbox_lag_seconds", () -> lagSeconds)
                .description("Age of the oldest event not yet delivered to Kafka").register(registry);
    }

    @Scheduled(fixedDelayString = "${flashsale.jobs.outbox-relay-interval}")
    public void relay() {
        try {
            int sent;
            do {
                sent = relayBatch();
            } while (sent == BATCH);
            lagSeconds = outbox.oldestUnpublishedSeconds();
        } catch (RuntimeException e) {
            failures.increment();
            log.warn("Outbox relay failed, will retry: {}", e.getMessage());
            try {
                lagSeconds = outbox.oldestUnpublishedSeconds();
            } catch (RuntimeException ignored) {
                // database unavailable too; the gauge keeps its last value
            }
        }
    }

    @Scheduled(fixedDelay = 30_000, initialDelay = 30_000)
    public void redriveUnconfirmed() {
        try {
            int n = outbox.requeueUnconfirmed(300, 500);
            if (n > 0) log.warn("Re-sending {} OrderPaid events that were published but never confirmed", n);
        } catch (RuntimeException e) {
            log.warn("Re-drive failed, will retry: {}", e.getMessage());
        }
    }

    private int relayBatch() {
        Integer n = tx.execute(status -> {
            List<OutboxRepository.Pending> batch = outbox.claimBatch(BATCH);
            if (batch.isEmpty()) return 0;
            List<CompletableFuture<?>> acks = new ArrayList<>();
            for (OutboxRepository.Pending p : batch) {
                // key = order id: all events of one order land on one partition, in order
                acks.add(kafka.send(topic, p.aggregateId().toString(), p.payload()));
            }
            try {
                CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException("Kafka did not acknowledge the batch: " + e.getMessage(), e);
            }
            outbox.markPublished(batch.stream().map(OutboxRepository.Pending::id).toList());
            published.increment(batch.size());
            return batch.size();
        });
        return n == null ? 0 : n;
    }
}
