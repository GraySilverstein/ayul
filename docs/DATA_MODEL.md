# Data Model Specification

All tables use `UUID` primary keys and timezone-aware UTC timestamps (`TIMESTAMPTZ`).

## Entities

1. **users** — Registered AYUL users.
2. **kiosks** — Authenticated physical kiosk devices with unique `kiosk_code` and active status.
3. **scans** — Core scan record.
   - Distinguishes `captured_at` (device capture time) from `received_at` (server ingestion time).
   - Unique constraint on `(kiosk_id, device_scan_id)` prevents duplicate device uploads.
   - Composite index on `(user_id, captured_at DESC)` supports longitudinal history queries.
4. **scan_claims** — Secure QR claim records.
   - Stores `token_hash` (unique SHA-256 hex digest), never raw QR tokens.
   - Tracks `expires_at`, `claimed_at`, `claimed_by_user_id`, and `status`.
5. **scan_payload_metadata** — References to raw scan payloads stored in external object storage (URI, content type, byte size, checksum).
6. **scan_results** — Derived scan result snapshots, including optional comparison link to a previous scan.
7. **processing_jobs** — Durable tracking of asynchronous processing/recalculation jobs (status, attempts, idempotency key, error summary).
8. **outbox_events** — Transactional outbox table for reliable asynchronous event publication to RabbitMQ.

## Partitioning Note

Premature table partitioning is intentionally omitted in this foundation milestone. Future partitioning (e.g., range partitioning `scans` by `captured_at`) should only be introduced after benchmarking realistic production volume.
