# BNPL System – Engineering Specification (Go + Kafka Monorepo)

---

# 1. Overview

This document defines a **production-ready backend architecture** for a Buy Now Pay Later (BNPL) system using:

- **Language:** Go (Golang)
- **Architecture:** Microservices (modular monorepo)
- **Communication:** Kafka (event-driven)
- **Database:** PostgreSQL (per service)
- **Deployment:** Docker + container orchestration (future: Kubernetes)

---

# 2. High-Level Architecture

## Core Principles

- Event-driven (Kafka)
- Strong consistency for financial data (Ledger)
- Eventual consistency across services
- Idempotent operations
- Fault-tolerant design

---

## Core Services

- API Gateway
- Order Service
- Installment Service
- Payment Service
- Ledger Service
- Scheduler Service
- Notification Service (optional v1)

---

# 3. Monorepo Structure

```
bnpl-system/
│
├── services/
│   ├── api-gateway/
│   ├── order-service/
│   ├── installment-service/
│   ├── payment-service/
│   ├── ledger-service/
│   ├── scheduler-service/
│
├── pkg/
│   ├── kafka/
│   │   ├── producer.go
│   │   ├── consumer.go
│   │   ├── config.go
│   │   └── dlq.go                   # Dead letter queue
│   ├── http/
│   │   ├── router.go
│   │   ├── middleware/
│   │   │   ├── auth.go
│   │   │   ├── rate_limit.go       # NEW
│   │   │   ├── logging.go
│   │   │   └── recovery.go
│   │   └── response.go
│   ├── db/
│   │   ├── postgres.go
│   │   ├── transaction.go
│   │   ├── migration.go
│   │   └── partitioning.go          # NEW
│   ├── cache/                       # NEW
│   │   ├── redis.go
│   │   └── distributed_lock.go
│   ├── logger/
│   │   └── zap.go
│   ├── config/
│   │   ├── loader.go
│   │   └── validator.go
│   ├── errors/
│   │   ├── codes.go
│   │   └── handler.go
│   ├── idempotency/
│   │   ├── key.go
│   │   ├── store.go
│   │   └── middleware.go
│   ├── money/                       # ENHANCED
│   │   ├── money.go
│   │   ├── currency.go
│   │   ├── exchange.go
│   │   └── rounding.go
│   ├── encryption/                  # NEW
│   │   ├── aes.go
│   │   └── tokenization.go
│   ├── circuitbreaker/              # NEW
│   │   └── breaker.go
│   ├── retry/                       # NEW
│   │   └── exponential.go
│   ├── saga/                        # NEW
│   │   ├── orchestrator.go
│   │   ├── compensation.go
│   │   └── state_machine.go
│   ├── audit/                       # NEW
│   │   └── logger.go
│   ├── metrics/                     # NEW
│   │   └── prometheus.go
│   └── tracing/                     # NEW
│       └── opentelemetry.go
│
├── contracts/
│   ├── order_events.go
│   ├── installment_events.go
│   ├── payment_events.go
│
├── infra/
│   ├── docker/
│   ├── kafka/
│   ├── postgres/
│
├── scripts/
├── go.work
└── README.md

```

---

# 4. Go Workspace Setup

At root:

```
go work init ./services/*

```

Each service:

```
go mod init bnpl/<service-name>

```

---

# 5. Service Internal Structure

Each service follows **clean architecture-lite**:

```
service-name/
├── cmd/
│   └── main.go
├── internal/
│   ├── handler/        # HTTP / Kafka handlers
│   ├── service/        # business logic
│   ├── repository/     # DB queries
│   ├── model/          # domain models
│   ├── events/         # event mapping

```

---

# 6. Shared Packages (pkg/)

## 6.1 Kafka Package

### Producer

- Publishes messages
- Handles retries (basic)

### Consumer

- Runs infinite loop
- Handles messages via handler function

---

## 6.2 HTTP Package

Responsibilities:

- Router setup
- Middleware (logging, recovery)
- JSON parsing

Example stack:

- net/http (preferred)
- or chi/gin

---

## 6.3 DB Package

- PostgreSQL connection
- Connection pooling
- Transaction helpers

---

## 6.4 Logger

- Structured logging (zap or logrus)

---

## 6.5 Idempotency

- Ensures safe reprocessing of events

---

## 6.6 Money

- Always use int64 (no floats)
- Represent in smallest unit (e.g. cents)

---

# 7. Communication Patterns

## 7.1 Synchronous (HTTP)

Used for:

- External requests (client → API Gateway)

Flow:  
Client → API Gateway → Service

---

## 7.2 Asynchronous (Kafka)

Used for:

- Inter-service communication

Topics:

- order.created
- installments.created
- installment.due
- payment.succeeded
- payment.failed

---

# 8. Event Contracts

Example:

```
type OrderCreated struct {
    OrderID string
    UserID  string
    Amount  int64
}

```

Rules:

- Version events when needed
- Avoid breaking changes
- Use JSON initially

---

# 9. HTTP Handling

## API Gateway Responsibilities

- Route requests
- Validate input
- Forward to services

---

## Example Flow

POST /orders

1. Validate request
2. Call Order Service
3. Return response

---

## Handler Structure

```
func (h *Handler) CreateOrder(w http.ResponseWriter, r *http.Request)

```

Responsibilities:

- Parse JSON
- Call service layer
- Return response

---

# 10. Kafka Consumption

Each service runs a consumer:

```
consumer.Consume(ctx, handler)

```

Handler responsibilities:

1. Deserialize event
2. Call business logic
3. Ensure idempotency

---

# 11. Database Design

## General Rules

- Each service has its own DB
- No shared DBs
- Communication via events only

---

## Order Service

Table: orders

- id
- user_id
- amount
- status
- created_at

---

## Installment Service

Table: installments

- id
- order_id
- due_date
- amount
- status

---

## Payment Service

Table: payments

- id
- installment_id
- status
- idempotency_key

---

## Ledger Service

Table: ledger_entries

- id
- account_id
- type (debit/credit)
- amount
- reference_id
- created_at

---

# 12. Scheduler Service

Responsibilities:

- Scan DB for due installments
- Emit `installment.due` events

Implementation options:

- Cron-based polling
- Delayed queue (future improvement)

---

# 13. Idempotency Strategy

## Why

Kafka = at-least-once delivery → duplicates possible

---

## Implementation

Table: idempotency_keys

- key
- processed_at

Flow:

1. Check if key exists
2. If yes → skip
3. If no → process + store key

---

# 14. Outbox Pattern (CRITICAL)

## Problem

DB write succeeds but Kafka publish fails

---

## Solution

1. Write event to `outbox_events` table
2. Background worker publishes to Kafka
3. Mark event as sent

---

# 15. Error Handling

- Retry transient errors
- Fail fast on critical errors
- Use DLQ (dead letter queue)

---

# 16. Retry Strategy

- Exponential backoff
- Max retry attempts
- Move to DLQ after failure

---

# 17. Observability

## Logging

- Structured logs

## Metrics

- Request latency
- Kafka lag

## Tracing

- Distributed tracing (future)

---

# 18. Deployment

## Docker Compose (local)

Services:

- Kafka
- Postgres
- All services

---

## Future

- Kubernetes
- CI/CD pipelines
- Auto scaling

---

# 19. Security

- Validate all inputs
- Authenticate requests (future)
- Encrypt sensitive data

---

# 20. Development Workflow

1. Add feature
2. Update contract (if needed)
3. Implement service logic
4. Add tests
5. Run locally via docker-compose

---

# 21. MVP Scope

Phase 1:

- Order creation
- Installment generation
- Payment simulation
- Ledger recording

---

# 22. Future Enhancements

- Real payment gateway integration
- Fraud detection
- Credit scoring
- User service
- Notifications

---

# 23. Key Engineering Guarantees

- No double charges (idempotency)
- No lost money (ledger)
- Recoverable failures (event-driven)
- Scalable system (Kafka)

---

# 24. Final Notes

This system is designed to:

- Be simple enough to implement
- Be realistic enough for production
- Demonstrate senior-level backend thinking

---

END OF SPEC
