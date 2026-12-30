"""Application configuration loaded from environment variables."""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed runtime configuration for the AYUL backend."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "ayul"
    app_env: str = "development"
    app_debug: bool = False
    log_level: str = "INFO"
    api_host: str = "0.0.0.0"
    api_port: int = 8000

    # Database
    database_url: str = Field(
        default="postgresql+asyncpg://ayul:ayul_dev_password@postgres:5432/ayul"
    )
    database_url_sync: str = Field(
        default="postgresql+psycopg://ayul:ayul_dev_password@postgres:5432/ayul"
    )
    db_pool_size: int = 10
    db_max_overflow: int = 20

    # Redis
    redis_url: str = "redis://redis:6379/0"

    # RabbitMQ / Celery
    rabbitmq_url: str = "amqp://ayul:ayul_dev_password@rabbitmq:5672//"
    celery_broker_url: str = "amqp://ayul:ayul_dev_password@rabbitmq:5672//"
    celery_result_backend: str = "redis://redis:6379/1"

    # Object Storage (S3-compatible / MinIO)
    s3_endpoint_url: str = "http://minio:9000"
    s3_access_key: str = "ayul_minio"
    s3_secret_key: str = "ayul_minio_password"
    s3_bucket: str = "ayul-scans"
    s3_region: str = "us-east-1"

    # Kiosk ingestion & QR claims
    kiosk_rate_limit_per_minute: int = 60
    kiosk_rate_limit_fail_open: bool = False
    qr_token_ttl_seconds: int = 120
    outbox_max_retries: int = 5
    outbox_lease_seconds: int = 60

    # Longitudinal analysis retry scheduling
    analysis_retry_base_delay_seconds: int = 5
    analysis_retry_max_delay_seconds: int = 300
    analysis_stale_lease_seconds: int = 120
    analysis_due_dispatch_interval_seconds: int = 5

    # Observability
    otel_service_name: str = "ayul-api"
    otel_exporter_otlp_endpoint: str = ""
    prometheus_enabled: bool = True


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
