package dev.orderflow.catalog;

public record Product(String sku, String name, String color, String size, int priceCents) {
}
