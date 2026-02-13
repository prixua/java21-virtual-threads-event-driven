# Java Virtual Threads Event-Driven System

## Quick Start

### 1. Start Kafka with Docker Compose

```sh
docker-compose up -d
```

### 2. Run the Application

```sh
./gradlew bootRun
```

## Testing the System

- **Create a single order:**
  ```sh
  curl -X POST http://localhost:8080/api/orders -H "Content-Type: application/json" -d '{"customerId":"CUST-001","productName":"Laptop","amount":1500.00}'
  ```

- **Bulk orders (to trigger circuit breaker):**
  ```sh
  curl -X POST "http://localhost:8080/api/orders/bulk?count=20"
  ```

- **Check circuit breaker status:**
  ```sh
  curl http://localhost:8080/api/circuit-breaker/status
  ```

- **Reset circuit breaker:**
  ```sh
  curl -X POST http://localhost:8080/api/circuit-breaker/reset
  ```

## Actuator Endpoints

- Health:           http://localhost:8080/actuator/health
- Circuit Breakers: http://localhost:8080/actuator/circuitbreakers

## Failure Simulation

Failure simulation is enabled by default. Adjust in `src/main/resources/application.yaml`:

```yaml
app:
  simulation:
    failure-rate: 0.3   # 30% failure rate
    failure-enabled: true
```

> Set `failure-enabled: false` to disable.
