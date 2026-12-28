package dev.orderflow.orders;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record Order(UUID id, String customerName, int totalCents, Instant createdAt, List<Line> lines) {

    public record Line(String sku, int quantity, int unitPriceCents) {
    }
}
