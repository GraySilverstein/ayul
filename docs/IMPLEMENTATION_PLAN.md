# Implementation Plan

## Foundation Milestone (Current)

- **Phase 1**: Repository and project initialization (`pyproject.toml`, `.gitignore`, `.env.example`, `README.md`, `docs/`).
- **Phase 2**: Docker infrastructure and service configuration (`Dockerfile`, `docker-compose.yml`, PostgreSQL, Redis, RabbitMQ, Celery worker, API service).
- **Phase 3**: Database integration, SQLAlchemy 2.x async models, and Alembic migrations.
- **Phase 4**: FastAPI application, structured logging, observability wiring, and health endpoints (`/health/live`, `/health/ready`).
- **Phase 5**: Automated tests (unit + integration against real PostgreSQL, Redis, RabbitMQ, Celery) and local verification.

## Next Milestone (Planned)

1. Kiosk authentication and `POST /api/v1/kiosks/scans` idempotent ingestion endpoint.
2. QR claim token issuance and atomic `POST /api/v1/scans/claim` workflow with transactional outbox commit.
3. Outbox publisher worker dispatching jobs to RabbitMQ / Celery.
4. User historical scan retrieval and previous-scan comparison endpoints.
5. Late-arriving scan detection and longitudinal recalculation task.
