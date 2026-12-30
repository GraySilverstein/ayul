# Requirements

## Confirmed Requirements

1. **Scale target**: Support millions of users and tens of millions of scans.
2. **Kiosk ingestion**: Authenticated kiosk scan uploads with duplicate prevention.
3. **Secure QR claim tokens**: Time-limited claim tokens looked up by cryptographically secure hash (never stored plaintext).
4. **Atomic scan ownership**: Exactly one user may claim a scan; ownership and outbox event commit in one PostgreSQL transaction.
5. **Timestamps**: Distinguish `captured_at` (when the kiosk captured the scan) from `received_at` (when the backend received it); store all timestamps in UTC.
6. **Longitudinal queries**: Support user-specific historical retrieval ordered by `(user_id, captured_at)` and previous-scan comparison.
7. **Asynchronous processing**: Offload scan processing and recalculation to Celery workers via RabbitMQ.
8. **Idempotency & retry safety**: Prevent duplicate device uploads and ensure retryable operations are idempotent.
9. **Observability**: Structured logging (never logging secrets, QR tokens, or health measurements), Prometheus metrics, OpenTelemetry tracing.
10. **Health endpoints**: `GET /health/live` and `GET /health/ready` (checking real dependencies).

## Assumptions (To Be Confirmed)

- Initial deployment uses a single PostgreSQL 16 instance without premature partitioning.
- Object storage (S3-compatible) will hold raw binary scan payloads; PostgreSQL stores payload metadata only.
- Specific clinical/health metric formulas are out of scope until formally supplied by AYUL; no medical algorithms are invented.
- Regulatory compliance claims (HIPAA, DPDP, GDPR, etc.) are deferred until formal review.
