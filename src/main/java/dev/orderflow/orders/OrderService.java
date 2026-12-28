package dev.orderflow.orders;

import dev.orderflow.catalog.Catalog;
import dev.orderflow.catalog.Product;
import dev.orderflow.inventory.Inventory;
import dev.orderflow.outbox.Outbox;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {
    /** {@code replayed} is true when the key had already produced this order. */
    public record Placement(Order order, boolean replayed) {
    }

    private final JdbcClient jdbc;
    private final Catalog catalog;
    private final Inventory inventory;
    private final Outbox outbox;

    OrderService(JdbcClient jdbc, Catalog catalog, Inventory inventory, Outbox outbox) {
        this.jdbc = jdbc;
        this.catalog = catalog;
        this.inventory = inventory;
        this.outbox = outbox;
    }

    // snippet:place
    @Transactional
    public Placement place(String idempotencyKey, OrderRequest request) {
        String fingerprint = request.fingerprint();
        List<Order.Line> lines = request.quantities().entrySet().stream().map(this::price).toList();
        Order order = new Order(UUID.randomUUID(), request.customerName().strip(),
                lines.stream().mapToInt(l -> l.quantity() * l.unitPriceCents()).sum(),
                Instant.now().truncatedTo(ChronoUnit.MICROS), lines);

        // 1. Claim the key. A concurrent request with the same key blocks on the unique
        //    index until we commit (then inserts nothing) or roll back (then proceeds).
        int claimed = jdbc.sql("""
                INSERT INTO orders (id, idempotency_key, request_hash, customer_name, total_cents, created_at)
                VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (idempotency_key) DO NOTHING""")
                .params(order.id(), idempotencyKey, fingerprint, order.customerName(),
                        order.totalCents(), Timestamp.from(order.createdAt()))
                .update();
        if (claimed == 0) {
            return replay(idempotencyKey, fingerprint);
        }

        // 2. Reserve stock. One failing line rolls back everything, including the key.
        for (Order.Line line : order.lines()) {
            if (!inventory.reserve(line.sku(), line.quantity())) {
                throw OrderException.outOfStock(line.sku());
            }
            jdbc.sql("INSERT INTO order_line (order_id, sku, quantity, unit_price_cents) VALUES (?, ?, ?, ?)")
                    .params(order.id(), line.sku(), line.quantity(), line.unitPriceCents())
                    .update();
        }

        // 3. Record the event in the same transaction. No call to Kafka happens here.
        outbox.orderPlaced(order.id(), order.totalCents(), order.lines());
        return new Placement(order, false);
    }
    // end-snippet

    private Order.Line price(Map.Entry<String, Integer> entry) {
        Product product = catalog.find(entry.getKey())
                .orElseThrow(() -> OrderException.unknownProduct(entry.getKey()));
        return new Order.Line(product.sku(), entry.getValue(), product.priceCents());
    }

    private Placement replay(String idempotencyKey, String fingerprint) {
        var existing = jdbc.sql("SELECT id, request_hash FROM orders WHERE idempotency_key = ?")
                .param(idempotencyKey)
                .query((rs, n) -> Map.entry(rs.getObject(1, UUID.class), rs.getString(2)))
                .single();
        if (!existing.getValue().equals(fingerprint)) {
            throw OrderException.keyReused();
        }
        return new Placement(get(existing.getKey()), true);
    }

    @Transactional(readOnly = true)
    public Order get(UUID id) {
        List<Order.Line> lines = jdbc
                .sql("SELECT sku, quantity, unit_price_cents FROM order_line WHERE order_id = ? ORDER BY sku")
                .param(id).query(Order.Line.class).list();
        return jdbc.sql("SELECT customer_name, total_cents, created_at FROM orders WHERE id = ?")
                .param(id)
                .query((rs, n) -> new Order(id, rs.getString(1), rs.getInt(2),
                        rs.getTimestamp(3).toInstant(), lines))
                .optional()
                .orElseThrow(OrderException::notFound);
    }

    @Transactional(readOnly = true)
    public List<Order> recent() {
        return jdbc.sql("SELECT id FROM orders ORDER BY created_at DESC LIMIT 20")
                .query(UUID.class).list().stream().map(this::get).toList();
    }
}
