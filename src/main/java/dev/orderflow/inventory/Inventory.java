package dev.orderflow.inventory;

import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class Inventory {
    private final JdbcClient jdbc;

    Inventory(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Map<String, Integer> availability() {
        return jdbc.sql("SELECT sku, available FROM stock")
                .query((rs, n) -> Map.entry(rs.getString(1), rs.getInt(2)))
                .list().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    // snippet:reserve
    /** Joins the caller's transaction: a reservation never commits without its order. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean reserve(String sku, int quantity) {
        // Check and decrement in ONE statement. PostgreSQL row-locks the stock row and
        // re-evaluates the WHERE clause after a concurrent writer commits.
        return jdbc.sql("UPDATE stock SET available = available - :q WHERE sku = :sku AND available >= :q")
                .param("q", quantity)
                .param("sku", sku)
                .update() == 1;
    }
    // end-snippet
}
