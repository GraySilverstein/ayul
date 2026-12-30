# AYUL — Kiosk Scan Claim & Longitudinal Processing Engine

Production-oriented Python backend for AYUL's kiosk scan ingestion, secure QR claim ownership, and longitudinal health-metric processing engine.

## Architecture Overview

AYUL is built as a **modular monolith** where the FastAPI API server and Celery background workers share the same domain codebase and can scale independently.

| Layer | Path | Responsibility |
| --- | --- | --- |
| API | `src/ayul/api/` | HTTP endpoints, request/response schemas, authentication, health checks |
| Domain | `src/ayul/domain/` | Core business rules for scans, claims, ownership, and processing |
| Services | `src/ayul/services/` | Application orchestration (ingestion, claiming, historical queries, metrics) |
| Repositories | `src/ayul/repositories/` | Database access layer (SQLAlchemy 2.x async) |
| Workers | `src/ayul/workers/` | Celery app, background processing, recalculation tasks |
| Infrastructure | `src/ayul/infrastructure/` | PostgreSQL, Redis, RabbitMQ, and object storage adapters |
| Observability | `src/ayul/observability/` | Structured logging (`structlog`), Prometheus metrics, OpenTelemetry tracing |

## Technology Stack

- **Python 3.12+**, **FastAPI**, **Pydantic v2**
- **PostgreSQL 16**, **SQLAlchemy 2.x (async)**, **Alembic**
- **Redis 7**, **RabbitMQ 3.13**, **Celery 5.4**
- **Docker & Docker Compose**
- **Pytest**, **HTTPX**, **Ruff**, **Mypy**
- **OpenTelemetry**, **Prometheus**, **Structlog**

## Quick Start (Docker Compose)

1. Copy the environment template:
   ```bash
   cp .env.example .env
   ```
2. Start all services:
   ```bash
   docker compose up -d --build
   ```
3. Run database migrations:
   ```bash
   docker compose exec api alembic upgrade head
   ```
4. Verify health endpoints:
   - Liveness: `GET http://localhost:8000/health/live`
   - Readiness: `GET http://localhost:8000/health/ready`
   - Swagger UI: `http://localhost:8000/docs`
   - OpenAPI JSON: `http://localhost:8000/openapi.json`

## Documentation

- [Architecture](docs/ARCHITECTURE.md)
- [Requirements](docs/REQUIREMENTS.md)
- [Data Model](docs/DATA_MODEL.md)
- [Implementation Plan](docs/IMPLEMENTATION_PLAN.md)
- [Engineering Decisions](docs/DECISIONS.md)

## Running Tests

```bash
docker compose exec api pytest
```
