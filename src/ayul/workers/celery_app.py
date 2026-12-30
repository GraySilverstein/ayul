"""Celery application configuration for AYUL background workers."""

from celery import Celery

from ayul.core.config import get_settings

settings = get_settings()

celery_app = Celery(
    "ayul",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    task_reject_on_worker_lost=True,
    task_default_queue="ayul.default",
    broker_connection_retry_on_startup=True,
)


@celery_app.task(name="ayul.health.ping")
def ping() -> dict[str, str]:
    """Lightweight worker health task."""
    return {"status": "ok"}


@celery_app.task(
    name="ayul.scans.process_claimed",
    bind=True,
    autoretry_for=(Exception,),
    retry_backoff=True,
    max_retries=3,
)
def process_claimed_scan(self, scan_id: str, job_id: str, idempotency_key: str) -> dict[str, str]:
    """Idempotent entry point for processing a newly claimed scan."""
    return {
        "scan_id": scan_id,
        "job_id": job_id,
        "idempotency_key": idempotency_key,
        "status": "accepted",
    }
