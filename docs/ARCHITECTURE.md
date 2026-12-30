# Architecture Specification

## Overview

AYUL is structured as a **modular monolith** in Python 3.12+. The HTTP API (`uvicorn` + FastAPI) and background workers (`celery`) share the same domain and repository packages while deploying and scaling independently.

```
src/ayul/
├── api/            # FastAPI routers, schemas, dependencies, middleware
├── core/           # Configuration (pydantic-settings), constants, exceptions
├── domain/         # Pure domain models, value objects, state rules
├── services/       # Use-case orchestration (ingestion, claim, history, metrics)
├── repositories/   # SQLAlchemy 2.x async repositories
├── workers/        # Celery app configuration and background tasks
├── infrastructure/ # PostgreSQL, Redis, RabbitMQ, object storage adapters
└── observability/  # Structlog JSON logging, Prometheus metrics, OpenTelemetry
```

## Key Architectural Principles

1. **PostgreSQL as Source of Truth**: Scan ownership, claim state, processing jobs, and transactional outbox events are durably persisted in PostgreSQL.
2. **Transactional Outbox Pattern**: State transitions (such as scan claiming) and corresponding outbox events will commit inside the same database transaction.
3. **Redis is Ephemeral**: Redis is used for caching and Celery result backend metadata, never as the sole durable record of processing work.
4. **RabbitMQ for Work Dispatch**: Celery workers consume asynchronous tasks via RabbitMQ.
5. **Graceful Degradation & Fail-Safe Defaults**: Readiness checks verify PostgreSQL, Redis, and RabbitMQ connectivity before serving traffic.
6. **Separation of Concerns**: External dependencies sit behind explicit adapter interfaces in `infrastructure/`.
