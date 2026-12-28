package dev.orderflow.orders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.orderflow.orders.OrderRequest.Line;
import java.util.List;
import org.junit.jupiter.api.Test;

class OrderRequestTest {
    @Test
    void mergesRepeatedSkusInAStableLockOrder() {
        var request = new OrderRequest("Ada", List.of(new Line("B", 1), new Line("A", 2), new Line("B", 3)));

        assertThat(request.quantities()).containsExactly(java.util.Map.entry("A", 2), java.util.Map.entry("B", 4));
    }

    @Test
    void appliesThePerSkuLimitAfterMerging() {
        var request = new OrderRequest("Ada", List.of(new Line("A", 6), new Line("A", 5)));

        assertThatThrownBy(request::quantities).isInstanceOf(OrderException.class);
    }

    @Test
    void fingerprintIgnoresLineOrderButNotContent() {
        var one = new OrderRequest("Ada", List.of(new Line("A", 1), new Line("B", 1)));
        var reordered = new OrderRequest(" Ada ", List.of(new Line("B", 1), new Line("A", 1)));
        var other = new OrderRequest("Ada", List.of(new Line("A", 2), new Line("B", 1)));

        assertThat(one.fingerprint()).isEqualTo(reordered.fingerprint()).isNotEqualTo(other.fingerprint());
    }
}
