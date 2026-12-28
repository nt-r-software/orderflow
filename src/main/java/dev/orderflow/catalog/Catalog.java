package dev.orderflow.catalog;

import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class Catalog {
    private static final String SELECT = "SELECT sku, name, color, size, price_cents FROM product";

    private final JdbcClient jdbc;

    Catalog(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<Product> all() {
        return jdbc.sql(SELECT + " ORDER BY sku").query(Product.class).list();
    }

    public Optional<Product> find(String sku) {
        return jdbc.sql(SELECT + " WHERE sku = ?").param(sku).query(Product.class).optional();
    }
}
