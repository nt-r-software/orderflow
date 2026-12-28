package dev.orderflow.outbox;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class Outbox {
    public static final String TOPIC = "orderflow.order-placed.v1";

    record OrderPlaced(UUID eventId, String type, int version, Instant occurredAt,
                       UUID orderId, int totalCents, List<?> lines) {
    }

    private final JdbcClient jdbc;
    private final JsonMapper json;

    Outbox(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    /** MANDATORY: refuses to run outside the business transaction it must be atomic with. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void orderPlaced(UUID orderId, int totalCents, List<?> lines) {
        UUID eventId = UUID.randomUUID();
        var event = new OrderPlaced(eventId, "OrderPlaced", 1, Instant.now(), orderId, totalCents, lines);
        jdbc.sql("INSERT INTO outbox (event_id, order_id, payload) VALUES (?, ?, ?)")
                .params(eventId, orderId, json.writeValueAsString(event))
                .update();
    }
}
