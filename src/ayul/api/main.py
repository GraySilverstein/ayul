"""FastAPI application factory for AYUL."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from starlette.responses import Response

from ayul.api.claims import router as claims_router
from ayul.api.health import router as health_router
from ayul.api.longitudinal import router as longitudinal_router
from ayul.api.scans import router as scans_router
from ayul.core.config import get_settings
from ayul.infrastructure.database import engine
from ayul.observability.logging import configure_logging

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    """Handle application startup and graceful shutdown."""
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info("ayul_api_starting", env=settings.app_env)
    yield
    await engine.dispose()
    logger.info("ayul_api_stopped")


def create_app() -> FastAPI:
    """Create and configure the FastAPI application instance."""
    settings = get_settings()
    app = FastAPI(
        title="AYUL API",
        description="Kiosk Scan Claim & Longitudinal Processing Engine",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
    )

    app.include_router(health_router)
    app.include_router(scans_router)
    app.include_router(claims_router)
    app.include_router(longitudinal_router)

    if settings.prometheus_enabled:

        @app.get("/metrics", include_in_schema=False)
        async def metrics() -> Response:
            return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


app = create_app()
