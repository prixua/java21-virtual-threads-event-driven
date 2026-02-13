package com.example.eventdriven.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Configuration;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class Resilience4jConfig {

    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final RetryRegistry retryRegistry;

    @PostConstruct
    public void init() {
        // Configure Circuit Breaker event listeners for orderProcessingService
        circuitBreakerRegistry.circuitBreaker("orderProcessingService")
                .getEventPublisher()
                .onStateTransition(event ->
                    log.info("🔴 [ORDER SERVICE] Circuit Breaker State Transition: {} -> {}",
                            event.getStateTransition().getFromState(),
                            event.getStateTransition().getToState()))
                .onError(event ->
                    log.debug("[ORDER SERVICE] Circuit Breaker Error: {}", event.getThrowable().getMessage()))
                .onSuccess(event ->
                    log.debug("[ORDER SERVICE] Circuit Breaker Success"))
                .onCallNotPermitted(event ->
                    log.warn("⚠️ [ORDER SERVICE] Circuit Breaker OPEN - Call not permitted"));

        // Configure Circuit Breaker event listeners for orderProducer
        circuitBreakerRegistry.circuitBreaker("orderProducer")
                .getEventPublisher()
                .onStateTransition(event ->
                    log.info("🔴 [KAFKA PRODUCER] Circuit Breaker State Transition: {} -> {}",
                            event.getStateTransition().getFromState(),
                            event.getStateTransition().getToState()))
                .onError(event ->
                    log.debug("[KAFKA PRODUCER] Circuit Breaker Error: {}", event.getThrowable().getMessage()))
                .onSuccess(event ->
                    log.debug("[KAFKA PRODUCER] Circuit Breaker Success"))
                .onCallNotPermitted(event ->
                    log.warn("⚠️ [KAFKA PRODUCER] Circuit Breaker OPEN - Call not permitted"));

        // Configure Retry event listeners for orderProcessingService
        retryRegistry.retry("orderProcessingService")
                .getEventPublisher()
                .onRetry(event -> {
                    log.warn("🔁 [ORDER SERVICE] RETRY attempt #{} after waiting {}ms (error: {})",
                            event.getNumberOfRetryAttempts(),
                            event.getWaitInterval().toMillis(),
                            event.getLastThrowable().getMessage());
                })
                .onSuccess(event -> {
                    if (event.getNumberOfRetryAttempts() > 0) {
                        log.info("✅ [ORDER SERVICE] Retry succeeded after {} attempt(s)",
                                event.getNumberOfRetryAttempts());
                    }
                })
                .onError(event -> {
                    log.error("❌ [ORDER SERVICE] All retry attempts exhausted after {} attempt(s) (last error: {})",
                            event.getNumberOfRetryAttempts(),
                            event.getLastThrowable().getMessage());
                });

        // Configure Retry event listeners for orderProducer
        retryRegistry.retry("orderProducer")
                .getEventPublisher()
                .onRetry(event -> {
                    log.warn("🔁 [KAFKA PRODUCER] RETRY attempt #{} after waiting {}ms (error: {})",
                            event.getNumberOfRetryAttempts(),
                            event.getWaitInterval().toMillis(),
                            event.getLastThrowable().getMessage());
                })
                .onSuccess(event -> {
                    if (event.getNumberOfRetryAttempts() > 0) {
                        log.info("✅ [KAFKA PRODUCER] Retry succeeded after {} attempt(s)",
                                event.getNumberOfRetryAttempts());
                    }
                })
                .onError(event -> {
                    log.error("❌ [KAFKA PRODUCER] All retry attempts exhausted after {} attempt(s) (last error: {})",
                            event.getNumberOfRetryAttempts(),
                            event.getLastThrowable().getMessage());
                });
    }
}

