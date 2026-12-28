package dev.orderflow.fulfilment;

import dev.orderflow.outbox.Outbox;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Stands in for a warehouse: it writes a fake picking ticket for each placed order. */
@Component
public class OrderPlacedConsumer {
    private final JdbcClient jdbc;
    private final JsonMapper json;

    OrderPlacedConsumer(JdbcClient jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    // snippet:consume
    @KafkaListener(topics = Outbox.TOPIC, groupId = "fulfilment")
    @Transactional
    public void on(String payload) {
        JsonNode event = json.readTree(payload);
        UUID eventId = UUID.fromString(event.required("eventId").asString());
        // Dedup marker and side effect commit together, so a redelivery does nothing.
        int first = jdbc.sql("INSERT INTO processed_event (event_id) VALUES (?) ON CONFLICT DO NOTHING")
                .param(eventId).update();
        if (first == 0) {
            return;
        }
        jdbc.sql("INSERT INTO picking_ticket (event_id, order_id) VALUES (?, ?)")
                .params(eventId, UUID.fromString(event.required("orderId").asString()))
                .update();
    }
    // end-snippet
}
