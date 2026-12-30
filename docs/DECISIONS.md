# Engineering Decisions (ADR Log)

## ADR-001: Modular Monolith Architecture
- **Decision**: Start with a modular monolith (`src/ayul/`) with separately scalable API and Celery worker processes.
- **Rationale**: Avoids premature microservice overhead while enforcing clear module boundaries (API, domain, services, repositories, workers, infrastructure, observability).

## ADR-002: PostgreSQL as Durable Source of Truth
- **Decision**: Use PostgreSQL 16 with SQLAlchemy 2.x async (`asyncpg`) and Alembic migrations.
- **Rationale**: Provides strong ACID guarantees required for atomic scan claiming, uniqueness constraints, and the transactional outbox pattern.

## ADR-003: Hashed Claim Tokens
- **Decision**: Store only cryptographically secure hashes (`token_hash`) of QR claim tokens in `scan_claims`.
- **Rationale**: Prevents token leakage if the database or logs are inspected.

## ADR-004: Separate `captured_at` and `received_at` Timestamps
- **Decision**: Store both `captured_at` and `received_at` as UTC `TIMESTAMPTZ` on `scans`.
- **Rationale**: Essential for detecting late-arriving kiosk uploads and ordering longitudinal history accurately by capture time.

## ADR-005: Defer Partitioning
- **Decision**: Do not partition `scans` in the initial schema.
- **Rationale**: Partitioning adds operational complexity and should follow measured benchmarks.
