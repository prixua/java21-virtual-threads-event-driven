package com.example.eventdriven.producer;

import com.example.eventdriven.model.OrderEvent;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.function.Supplier;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final RetryRegistry retryRegistry;

    @Value("${kafka.topics.order-events}")
    private String orderEventsTopic;

    public void sendOrderEvent(OrderEvent orderEvent) {
        log.info("\uD83D\uDCE4 Sending order event to Kafka: {}", orderEvent.getOrderId());

        CircuitBreaker circuitBreaker = circuitBreakerRegistry.circuitBreaker("orderProducer");
        Retry retry = retryRegistry.retry("orderProducer");

        Supplier<Void> supplier = () -> {
            kafkaTemplate.send(orderEventsTopic, orderEvent.getOrderId(), orderEvent)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.info("✅ Order event sent successfully: {}", orderEvent.getOrderId());
                    } else {
                        log.error("❌ Failed to send order event: {}", orderEvent.getOrderId(), ex);
                        throw new RuntimeException("Failed to send to Kafka", ex);
                    }
                });
            return null;
        };

        // Aplica Retry e Circuit Breaker
        Supplier<Void> decorated = Retry.decorateSupplier(retry, 
            CircuitBreaker.decorateSupplier(circuitBreaker, supplier));

        try {
            decorated.get();
        } catch (Exception ex) {
            log.error("❌ [Resilience4j] Failed to send order event after retries/circuit breaker: {}", orderEvent.getOrderId(), ex);
            throw ex;
        }
    }
}
