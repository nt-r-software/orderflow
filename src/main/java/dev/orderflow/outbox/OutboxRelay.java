package dev.orderflow.outbox;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private record Pending(UUID eventId, UUID orderId, String payload) {
    }

    private final JdbcClient jdbc;
    private final KafkaOperations<String, String> kafka;

    OutboxRelay(JdbcClient jdbc, KafkaOperations<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    // snippet:relay
    /** At-least-once: a crash between the broker ack and the commit republishes the event. */
    @Transactional
    public int publishPending() {
        // SKIP LOCKED lets a second instance take other rows instead of waiting or double-sending.
        // Fewest attempts first, so one failing event cannot block the ones behind it.
        List<Pending> batch = jdbc.sql("""
                SELECT event_id, order_id, payload FROM outbox WHERE published_at IS NULL
                ORDER BY attempts, created_at LIMIT 20 FOR UPDATE SKIP LOCKED""")
                .query(Pending.class).list();
        int sent = 0;
        for (Pending event : batch) {
            try {
                kafka.send(Outbox.TOPIC, event.orderId().toString(), event.payload()).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                log.warn("Publishing event {} failed; it stays in the outbox", event.eventId(), e);
                jdbc.sql("UPDATE outbox SET attempts = attempts + 1 WHERE event_id = ?")
                        .param(event.eventId()).update();
                break; // the broker is probably down: try again on the next tick
            }
            jdbc.sql("UPDATE outbox SET published_at = now(), attempts = attempts + 1 WHERE event_id = ?")
                    .param(event.eventId()).update();
            sent++;
        }
        return sent;
    }
    // end-snippet
}
