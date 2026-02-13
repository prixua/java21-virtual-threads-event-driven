package com.example.eventdriven.service;

import com.example.eventdriven.model.OrderEvent;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProcessingService {

    private final Random random = new Random();
    private final ConcurrentHashMap<String, AtomicInteger> retryAttempts = new ConcurrentHashMap<>();
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final RetryRegistry retryRegistry;

    @Value("${app.simulation.failure-rate}")
    private double failureRate;

    @Value("${app.simulation.failure-enabled}")
    private boolean failureEnabled;

    public void processOrder(OrderEvent orderEvent) {
        CircuitBreaker circuitBreaker = circuitBreakerRegistry.circuitBreaker("orderProcessingService");
        Retry retry = retryRegistry.retry("orderProcessingService");

        Supplier<Void> supplier = () -> {
            processOrderInternal(orderEvent);
            return null;
        };

        // Aplica Retry e Circuit Breaker
        Supplier<Void> decorated = Retry.decorateSupplier(retry, 
            CircuitBreaker.decorateSupplier(circuitBreaker, supplier));

        try {
            decorated.get();
        } catch (Exception ex) {
            log.error("❌ [Resilience4j] Failed to process order after retries/circuit breaker: {}", orderEvent.getOrderId(), ex);
            throw ex;
        }
    }

    private void processOrderInternal(OrderEvent orderEvent) {
        // Track retry attempts per order
        AtomicInteger attempt = retryAttempts.computeIfAbsent(
            orderEvent.getOrderId(),
            k -> new AtomicInteger(0)
        );
        int currentAttempt = attempt.incrementAndGet();

        log.info("🔄 [ATTEMPT {}] Processing order: {} (Thread: {})",
                currentAttempt,
                orderEvent.getOrderId(),
                Thread.currentThread());

        // Simulate processing time
        simulateProcessing();

        // Simulate failures
        if (failureEnabled && shouldFail()) {
            log.error("💥 [ATTEMPT {}] Simulated failure for order: {} - Exception will be thrown for retry",
                    currentAttempt,
                    orderEvent.getOrderId());
            throw new RuntimeException("Simulated service failure for order: " + orderEvent.getOrderId());
        }

        // Success - cleanup attempt counter
        retryAttempts.remove(orderEvent.getOrderId());
        orderEvent.setStatus("PROCESSED");
        orderEvent.setTimestamp(LocalDateTime.now());
        log.info("✅ [ATTEMPT {}] Order processed successfully: {}",
                currentAttempt,
                orderEvent.getOrderId());
    }


    private boolean shouldFail() {
        return random.nextDouble() < failureRate;
    }

    private void simulateProcessing() {
        try {
            Thread.sleep(500 + random.nextInt(500));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Processing interrupted", e);
        }
    }
}
