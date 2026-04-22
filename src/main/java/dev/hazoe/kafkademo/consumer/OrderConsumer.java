package dev.hazoe.kafkademo.consumer;

import dev.hazoe.kafkademo.model.Order;
import dev.hazoe.kafkademo.model.OrderStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    @KafkaListener(topics = "${kafka.topic.orders}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeOrder(
            @Payload Order order,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Received order: id={}, partition={}, offset={}", order.getOrderId(), partition, offset);

        processOrder(order);
    }

    private void processOrder(Order order) {
        // Simulate order processing
        log.info("Processing order {} for customer {}: {} x{}",
                order.getOrderId(), order.getCustomerId(), order.getProduct(), order.getQuantity());

        order.setStatus(OrderStatus.CONFIRMED);

        log.info("Order {} confirmed. Total: ${}", order.getOrderId(), order.getTotalPrice());
    }
}
