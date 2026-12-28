package dev.orderflow.orders;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

public record OrderRequest(
        @NotBlank @Size(max = 80) String customerName,
        @NotEmpty @Size(max = 20) List<@NotNull @Valid Line> lines) {

    public record Line(@NotBlank @Size(max = 40) String sku, @Min(1) @Max(10) int quantity) {
    }

    static final int MAX_PER_SKU = 10;

    /** Repeated SKUs are merged; sorted order gives every transaction the same lock order. */
    SortedMap<String, Integer> quantities() {
        SortedMap<String, Integer> merged = new TreeMap<>();
        lines.forEach(line -> merged.merge(line.sku(), line.quantity(), Integer::sum));
        merged.forEach((sku, quantity) -> {
            if (quantity > MAX_PER_SKU) {
                throw OrderException.invalid("At most " + MAX_PER_SKU + " units of " + sku + " per order");
            }
        });
        return merged;
    }

    /** Fingerprint of the meaning of a request, used to detect a reused idempotency key. */
    String fingerprint() {
        String name = customerName.strip();
        // Length prefix: a crafted name must not be able to imitate the line list.
        String canonical = name.length() + ":" + name + quantities();
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
