package dev.hazoe.kafkademo.controller;

import dev.hazoe.kafkademo.model.Order;
import dev.hazoe.kafkademo.producer.OrderProducer;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderProducer orderProducer;

    public OrderController(OrderProducer orderProducer) {
        this.orderProducer = orderProducer;
    }

    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(@RequestBody CreateOrderRequest request) {
        String orderId = UUID.randomUUID().toString();

        Order order = new Order(
                orderId,
                request.customerId(),
                request.product(),
                request.quantity(),
                request.unitPrice().multiply(BigDecimal.valueOf(request.quantity()))
        );

        orderProducer.sendOrder(order);

        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body(Map.of(
                        "orderId", orderId,
                        "message", "Order submitted for processing"
                ));
    }

    public record CreateOrderRequest(
            String customerId,
            String product,
            int quantity,
            BigDecimal unitPrice
    ) {}
}
