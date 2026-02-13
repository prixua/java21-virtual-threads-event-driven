package com.example.eventdriven.consumer;

import com.example.eventdriven.model.OrderEvent;
import com.example.eventdriven.service.OrderProcessingService;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderConsumer {

    private final OrderProcessingService orderProcessingService;

    @KafkaListener(
            topics = "${kafka.topics.order-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderEvent(OrderEvent orderEvent) {
        log.info("📥 Received order event from Kafka: {} (Thread: {})",
                orderEvent.getOrderId(),
                Thread.currentThread());
        
        try {
            // Process with Resilience4j Circuit Breaker and Retry
            // Kafka DefaultErrorHandler will handle retries if Resilience4j fails
            orderProcessingService.processOrder(orderEvent);
        } catch (CallNotPermittedException e) {
            log.error("⚠️ [Resilience4j] Circuit Breaker OPEN - Skipping order: {}", orderEvent.getOrderId());
            // Don't rethrow - circuit is open, no point in retrying
        } catch (Exception e) {
            // Rethrow to trigger Kafka retry mechanism as last resort
            log.error("❌ Error processing order: {} - Will be retried by Kafka", orderEvent.getOrderId());
            throw new RuntimeException("Failed to process order", e);
        }
    }
}
