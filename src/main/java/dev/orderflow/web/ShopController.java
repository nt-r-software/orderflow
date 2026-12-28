package dev.orderflow.web;

import dev.orderflow.catalog.Catalog;
import dev.orderflow.catalog.Product;
import dev.orderflow.inventory.Inventory;
import dev.orderflow.orders.Order;
import dev.orderflow.orders.OrderRequest;
import dev.orderflow.orders.OrderService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
class ShopController {
    record CatalogItem(Product product, int available) {
    }

    record Pipeline(int outboxPending, int outboxPublished, int pickingTickets) {
    }

    private final Catalog catalog;
    private final Inventory inventory;
    private final OrderService orders;
    private final JdbcClient jdbc;

    ShopController(Catalog catalog, Inventory inventory, OrderService orders, JdbcClient jdbc) {
        this.catalog = catalog;
        this.inventory = inventory;
        this.orders = orders;
        this.jdbc = jdbc;
    }

    @GetMapping("/products")
    List<CatalogItem> products() {
        var stock = inventory.availability();
        return catalog.all().stream()
                .map(p -> new CatalogItem(p, stock.getOrDefault(p.sku(), 0)))
                .toList();
    }

    @PostMapping("/orders")
    ResponseEntity<Order> place(
            @RequestHeader("Idempotency-Key") @Pattern(regexp = "[A-Za-z0-9_-]{8,64}") String key,
            @Valid @RequestBody OrderRequest request) {
        var placement = orders.place(key, request);
        var response = placement.replayed()
                ? ResponseEntity.ok().header("Idempotent-Replay", "true")
                : ResponseEntity.created(URI.create("/api/orders/" + placement.order().id()));
        return response.body(placement.order());
    }

    @GetMapping("/orders")
    List<Order> recent() {
        return orders.recent();
    }

    @GetMapping("/orders/{id}")
    Order order(@PathVariable UUID id) {
        return orders.get(id);
    }

    @GetMapping("/pipeline")
    Pipeline pipeline() {
        return jdbc.sql("""
                SELECT (SELECT count(*) FROM outbox WHERE published_at IS NULL),
                       (SELECT count(*) FROM outbox WHERE published_at IS NOT NULL),
                       (SELECT count(*) FROM picking_ticket)""")
                .query((rs, n) -> new Pipeline(rs.getInt(1), rs.getInt(2), rs.getInt(3)))
                .single();
    }
}
