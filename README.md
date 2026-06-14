# KafkaDemo — Production-Grade .NET 8 Kafka Pub/Sub

A complete, production-ready example of Kafka event streaming in .NET 8, using a real-world **e-commerce order lifecycle** as the use case.

---

## Architecture Overview

```
┌─────────────────────────┐         ┌──────────────────────────┐
│   KafkaDemo.Publisher   │         │   KafkaDemo.Consumer     │
│   (ASP.NET Core API)    │         │   (Worker Service)       │
│                         │         │                          │
│  POST /api/orders  ──── │──────►  │  OrderEventsConsumer     │
│  POST /api/orders/      │ Kafka   │    ├── OrderPlaced        │
│       {id}/shipped      │ topic:  │    ├── PaymentConfirmed   │
│  POST /api/orders/      │ order-  │    ├── OrderShipped       │
│       {id}/cancel       │ events  │    └── OrderCancelled     │
└─────────────────────────┘         └──────────────────────────┘
         │                                       │
         └──────── order-events.dlq ─────────────┘
                   (Dead Letter Queue)
```

---

## Project Structure

```
KafkaDemo/
├── src/
│   ├── KafkaDemo.Domain/          # Domain events (pure C# records, no dependencies)
│   ├── KafkaDemo.Shared/          # Interfaces, envelope, config models
│   ├── KafkaDemo.Infrastructure/  # Kafka producer + consumer base (Confluent SDK)
│   ├── KafkaDemo.Publisher/       # ASP.NET Core Web API — publishes events
│   └── KafkaDemo.Consumer/        # Worker Service — consumes and handles events
└── docker/
    ├── docker-compose.yml          # Full local stack (Kafka KRaft + UI + services)
    ├── Dockerfile.Publisher
    └── Dockerfile.Consumer
```

---

## NuGet Packages Used

| Package | Version | Why |
|---|---|---|
| `Confluent.Kafka` | 2.6.0 | Official .NET Kafka client by Confluent — most complete, production-tested |
| `Polly` | 8.4.1 | Resilience: retry with exponential backoff on transient publish failures |
| `Microsoft.Extensions.Hosting` | 8.0.0 | `BackgroundService` for the consumer poll loop |
| `Microsoft.Extensions.Options` | 8.0.0 | Strongly-typed config with startup validation |
| `Swashbuckle.AspNetCore` | 6.6.2 | Swagger UI for publisher API |

---

## Key Production Patterns

### 1. Exactly-Once Producer Semantics
```json
"EnableIdempotence": true,
"Acks": "all",
"MessageSendMaxRetries": 3
```
Idempotent producer + `acks=all` ensures messages aren't duplicated on broker retry and aren't lost if a broker fails.

### 2. Manual Offset Commit (At-Least-Once Consumer)
```csharp
EnableAutoCommit = false
// Offset committed only AFTER successful handler execution
consumer.Commit(result);
```
The offset is only committed after `ProcessMessageAsync` succeeds. If the process crashes mid-handling, the message is redelivered — no silent data loss.

### 3. Message Envelope Pattern
Every message is wrapped in `MessageEnvelope<T>`:
```json
{
  "messageId": "...",
  "correlationId": "...",
  "eventType": "order.placed",
  "schemaVersion": 1,
  "source": "order-service",
  "timestamp": "...",
  "data": { /* the actual event */ }
}
```
Consumers can route/filter/trace without touching the payload.

### 4. Dead Letter Queue
Messages that fail deserialization, or exceed 3 processing retries, are forwarded to `order-events.dlq` with headers:
- `X-Original-Topic`
- `X-Failure-Reason`
- `X-Retry-Count`
- `X-Correlation-Id`

### 5. Partition Key Strategy
All events for the same customer use `CustomerId` as the partition key — guaranteeing ordering per customer across all order lifecycle events.

### 6. Scoped DI per Message
The consumer creates a fresh `IServiceScope` per message, allowing scoped services (e.g. `DbContext`) to work correctly:
```csharp
await using var scope = _scopeFactory.CreateAsyncScope();
var handler = scope.ServiceProvider.GetRequiredService<THandler>();
```

### 7. Health Checks
Publisher exposes `GET /health` backed by a Kafka broker connectivity check — suitable for Kubernetes liveness/readiness probes.

---

## Quick Start

### Prerequisites
- Docker + Docker Compose
- .NET 8 SDK (for local dev without Docker)

### Run Everything with Docker

```bash
cd docker
docker compose up --build
```

| Service | URL |
|---|---|
| Publisher API | http://localhost:5000/swagger |
| Kafka UI | http://localhost:8080 |
| Health check | http://localhost:5000/health |

### Run Locally (without Docker for services)

```bash
# Start Kafka only
cd docker
docker compose up kafka kafka-init kafka-ui

# Terminal 1 — Publisher
cd src/KafkaDemo.Publisher
dotnet run

# Terminal 2 — Consumer
cd src/KafkaDemo.Consumer
dotnet run
```

---

## Example API Calls

### Place an Order
```bash
curl -X POST http://localhost:5000/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-123",
    "items": [
      { "productId": "prod-abc", "productName": "Widget Pro", "quantity": 2, "unitPrice": 29.99 }
    ],
    "currency": "USD",
    "shippingAddress": "123 Main St, Springfield"
  }'
```

### Confirm Payment
```bash
curl -X POST http://localhost:5000/api/orders/{orderId}/payment-confirmed \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-123",
    "paymentReference": "pay_xyz_123",
    "amountCharged": 59.98,
    "currency": "USD"
  }'
```
t
### Scale Consumers Horizontally
```bash
docker compose up --scale consumer=3
```
Kafka automatically rebalances the 6 partitions across all 3 consumer instances.

---

## Production Checklist

- [ ] Set `SASL_SSL` security protocol and credentials via environment variables / secrets manager
- [ ] Replace `localhost:9092` with actual broker addresses per environment
- [ ] Set replication factor ≥ 3 for production topics
- [ ] Add OpenTelemetry tracing propagation via `CorrelationId` header
- [ ] Wire in a real `DbContext` / outbox table in event handlers
- [ ] Add Prometheus metrics (consumer lag, publish latency)
- [ ] Configure consumer group to match your service name (`GroupId`)
- [ ] Use Confluent Schema Registry + Avro/Protobuf for schema evolution at scale

---

## Environment Variable Overrides (Production)
All settings in `appsettings.json` can be overridden via environment variables using `__` as separator:

```bash
Kafka__BootstrapServers=prod-broker1:9092,prod-broker2:9092
Kafka__Consumer__GroupId=order-service-prod
Kafka__Producer__Acks=all
```
