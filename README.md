# fintrack-backend — Real-Time Event-Driven Analytics Platform

> **Stack:** Java 17 · Spring Boot 3 · Apache Kafka · MySQL · Flyway · Docker · GitHub Actions · Testcontainers

Production-grade backend for a real-time financial analytics platform built on event-driven microservice architecture.

> 🖥️ **Frontend repo:** [fintrack](https://github.com/Kowshika-Thunga/fintrack)

## Architecture

```
POST /api/v1/transactions
         │
   [Spring Boot REST API]
         │
   Kafka Producer (keyed by accountId → ordered per account)
         │
   ┌─────▼──────────────────────────┐
   │  fintrack.transactions          │  6 partitions
   │  (Kafka Topic)                  │
   └─────┬──────────────────────────┘
         │
   Kafka Consumer (idempotent · manual ack · DLT after 3 retries)
         │
   [MySQL + Spring Data JPA]
   (Flyway schema versioning)
         │
   GET /api/v1/transactions/analytics/summary
```

## Key Design Decisions

| Concern | Solution |
|---------|----------|
| Message ordering | Kafka key = `accountId` → same partition per account |
| Idempotency | `transactionId` unique constraint — consumer skips duplicates |
| Fault tolerance | Dead Letter Topic after 3 retries with 1s fixed back-off |
| Schema versioning | Flyway migrations — no `ddl-auto: create` in production |
| At-least-once delivery | Manual `Acknowledgment` — ack only on successful persist |
| Integration tests | Testcontainers spins up real MySQL + Kafka in CI |

## Project Structure

```
backend/
├── src/main/java/com/fintrack/
│   ├── controller/          # REST API (submit, query, analytics)
│   ├── service/             # Business logic
│   ├── kafka/
│   │   ├── TransactionProducer.java   # publishes keyed events
│   │   └── TransactionConsumer.java   # idempotent consumer + DLT handler
│   ├── model/               # Transaction JPA entity
│   ├── repository/          # Spring Data JPA + custom JPQL queries
│   └── config/              # KafkaConfig (topics, producer, consumer, error handler)
└── src/test/
    └── TransactionIntegrationTest.java  # Testcontainers (MySQL + Kafka)

db/migration/
└── V1__create_transactions_table.sql    # Flyway — owns schema
```

## Running Locally

```bash
# Start Kafka + MySQL + app
docker compose up -d

# Submit a transaction (async via Kafka)
curl -X POST http://localhost:8080/api/v1/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "accountId": "ACC-001",
    "type": "CREDIT",
    "amount": 500.00,
    "currency": "EUR",
    "description": "Salary"
  }'

# Query transactions for an account
curl http://localhost:8080/api/v1/transactions/ACC-001

# Analytics summary (per-account balances)
curl http://localhost:8080/api/v1/transactions/analytics/summary

# Health check
curl http://localhost:8080/actuator/health
```

## Running Tests

```bash
cd backend
mvn verify
# Testcontainers pulls real MySQL + Kafka images and runs integration tests
```

## API Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/api/v1/transactions` | Submit transaction → published to Kafka |
| `GET`  | `/api/v1/transactions/{accountId}` | All transactions for account |
| `GET`  | `/api/v1/transactions/{accountId}?from=&to=` | Date-range filter |
| `GET`  | `/api/v1/transactions/analytics/summary` | Per-account balance summary |
| `GET`  | `/actuator/health` | Health check |

## CI/CD

GitHub Actions pipeline on every push to `main`:
1. **Test** — Testcontainers integration tests (real Kafka + MySQL)
2. **Build** — Maven package
3. **Docker** — multi-stage build, push to GHCR

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKERS` | `localhost:9092` | Kafka bootstrap servers |
| `DB_HOST` | `localhost` | MySQL host |
| `DB_USER` | `fintrack` | MySQL username |
| `DB_PASS` | `fintrack` | MySQL password |
