package dev.orderflow.orders;

import org.springframework.http.HttpStatus;
import org.springframework.web.ErrorResponseException;
import org.springframework.http.ProblemDetail;

/** Business rejection, rendered as an RFC 9457 problem. Being unchecked, it rolls the transaction back. */
public class OrderException extends ErrorResponseException {

    private OrderException(HttpStatus status, String detail) {
        super(status, ProblemDetail.forStatusAndDetail(status, detail), null);
    }

    static OrderException invalid(String detail) {
        return new OrderException(HttpStatus.BAD_REQUEST, detail);
    }

    static OrderException unknownProduct(String sku) {
        return new OrderException(HttpStatus.UNPROCESSABLE_CONTENT, "Unknown product " + sku);
    }

    static OrderException outOfStock(String sku) {
        return new OrderException(HttpStatus.CONFLICT, "Not enough stock for " + sku);
    }

    static OrderException keyReused() {
        return new OrderException(HttpStatus.UNPROCESSABLE_CONTENT,
                "Idempotency-Key was already used with a different request");
    }

    static OrderException notFound() {
        return new OrderException(HttpStatus.NOT_FOUND, "Order not found");
    }
}
