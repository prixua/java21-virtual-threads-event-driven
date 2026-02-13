package com.example.eventdriven.controller;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/circuit-breaker")
@RequiredArgsConstructor
public class CircuitBreakerController {

    private final CircuitBreakerRegistry circuitBreakerRegistry;

    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getCircuitBreakerStatus() {
        Map<String, Object> status = new HashMap<>();
        
        // Status do Circuit Breaker do serviço de processamento
        CircuitBreaker orderServiceCB = circuitBreakerRegistry.circuitBreaker("orderProcessingService");
        Map<String, Object> orderServiceStatus = new HashMap<>();
        orderServiceStatus.put("state", orderServiceCB.getState().toString());
        orderServiceStatus.put("metrics", getCircuitBreakerMetrics(orderServiceCB));
        orderServiceStatus.put("description", getStateDescription(orderServiceCB.getState()));
        orderServiceStatus.put("info", getStateInfo(orderServiceCB.getState()));
        
        // Status do Circuit Breaker do produtor Kafka
        CircuitBreaker orderProducerCB = circuitBreakerRegistry.circuitBreaker("orderProducer");
        Map<String, Object> orderProducerStatus = new HashMap<>();
        orderProducerStatus.put("state", orderProducerCB.getState().toString());
        orderProducerStatus.put("metrics", getCircuitBreakerMetrics(orderProducerCB));
        orderProducerStatus.put("description", getStateDescription(orderProducerCB.getState()));
        orderProducerStatus.put("info", getStateInfo(orderProducerCB.getState()));
        
        status.put("orderProcessingService", orderServiceStatus);
        status.put("orderProducer", orderProducerStatus);
        
        return ResponseEntity.ok(status);
    }

    @PostMapping("/reset/{name}")
    public ResponseEntity<Map<String, String>> resetCircuitBreaker(@PathVariable String name) {
        CircuitBreaker circuitBreaker = circuitBreakerRegistry.circuitBreaker(name);
        circuitBreaker.reset();
        log.info("🔄 Circuit breaker '{}' reset to CLOSED state", name);
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "RESET");
        response.put("name", name);
        response.put("state", circuitBreaker.getState().toString());
        response.put("message", "Circuit breaker has been reset to CLOSED state");
        return ResponseEntity.ok(response);
    }

    @PostMapping("/reset")
    public ResponseEntity<Map<String, String>> resetAllCircuitBreakers() {
        circuitBreakerRegistry.circuitBreaker("orderProcessingService").reset();
        circuitBreakerRegistry.circuitBreaker("orderProducer").reset();
        log.info("🔄 All circuit breakers reset to CLOSED state");
        
        Map<String, String> response = new HashMap<>();
        response.put("status", "RESET");
        response.put("message", "All circuit breakers have been reset to CLOSED state");
        return ResponseEntity.ok(response);
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> health = new HashMap<>();
        
        CircuitBreaker orderServiceCB = circuitBreakerRegistry.circuitBreaker("orderProcessingService");
        CircuitBreaker orderProducerCB = circuitBreakerRegistry.circuitBreaker("orderProducer");
        
        boolean isHealthy = orderServiceCB.getState() == CircuitBreaker.State.CLOSED 
                         && orderProducerCB.getState() == CircuitBreaker.State.CLOSED;
        
        health.put("status", isHealthy ? "UP" : "DEGRADED");
        health.put("orderProcessingService", Map.of(
            "state", orderServiceCB.getState().toString(),
            "healthy", orderServiceCB.getState() == CircuitBreaker.State.CLOSED
        ));
        health.put("orderProducer", Map.of(
            "state", orderProducerCB.getState().toString(),
            "healthy", orderProducerCB.getState() == CircuitBreaker.State.CLOSED
        ));

        return ResponseEntity.ok(health);
    }

    private Map<String, Object> getCircuitBreakerMetrics(CircuitBreaker circuitBreaker) {
        Map<String, Object> metrics = new HashMap<>();
        CircuitBreaker.Metrics cbMetrics = circuitBreaker.getMetrics();
        
        metrics.put("failureRate", String.format("%.2f%%", cbMetrics.getFailureRate()));
        metrics.put("numberOfBufferedCalls", cbMetrics.getNumberOfBufferedCalls());
        metrics.put("numberOfFailedCalls", cbMetrics.getNumberOfFailedCalls());
        metrics.put("numberOfSuccessfulCalls", cbMetrics.getNumberOfSuccessfulCalls());
        metrics.put("numberOfNotPermittedCalls", cbMetrics.getNumberOfNotPermittedCalls());
        
        return metrics;
    }

    private String getStateDescription(CircuitBreaker.State state) {
        return switch (state) {
            case CLOSED -> "Circuit is closed - all requests are allowed";
            case OPEN -> "Circuit is open - requests are rejected";
            case HALF_OPEN -> "Circuit is half-open - testing if service recovered";
            default -> "Unknown state";
        };
    }

    private String getStateInfo(CircuitBreaker.State state) {
        return switch (state) {
            case CLOSED -> "✅ Circuit is CLOSED - Requests are flowing normally";
            case OPEN -> "🔴 Circuit is OPEN - Requests are being blocked";
            case HALF_OPEN -> "🟡 Circuit is HALF_OPEN - Testing if service recovered";
            default -> "❓ Unknown state";
        };
    }
}
