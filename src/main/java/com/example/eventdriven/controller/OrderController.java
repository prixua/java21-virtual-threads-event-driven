package com.example.eventdriven.controller;

import com.example.eventdriven.model.OrderEvent;
import com.example.eventdriven.producer.OrderProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderProducer orderProducer;

    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(@RequestBody OrderRequest request) {
        String orderId = UUID.randomUUID().toString();
        
        OrderEvent orderEvent = new OrderEvent(
                orderId,
                request.customerId(),
                request.productName(),
                request.amount(),
                LocalDateTime.now(),
                "CREATED"
        );

        orderProducer.sendOrderEvent(orderEvent);

        log.info("🆕 Order created and sent to Kafka: {}", orderId);

        return ResponseEntity.ok(Map.of(
                "orderId", orderId,
                "status", "SENT_TO_KAFKA",
                "message", "Order is being processed"
        ));
    }

    @PostMapping("/bulk")
    public ResponseEntity<Map<String, Object>> createBulkOrders(
            @RequestParam(defaultValue = "10") int count) {
        
        log.info("📦 Creating {} bulk orders", count);
        
        for (int i = 0; i < count; i++) {
            String orderId = UUID.randomUUID().toString();
            
            OrderEvent orderEvent = new OrderEvent(
                    orderId,
                    "CUSTOMER-" + i,
                    "Product-" + i,
                    100.0 + (i * 10),
                    LocalDateTime.now(),
                    "CREATED"
            );

            orderProducer.sendOrderEvent(orderEvent);
        }

        return ResponseEntity.ok(Map.of(
                "count", count,
                "status", "SENT_TO_KAFKA",
                "message", count + " orders are being processed"
        ));
    }

    public record OrderRequest(
            String customerId,
            String productName,
            Double amount
    ) {}
}
