"""Health check API endpoints."""

from fastapi import APIRouter, Response, status
from pydantic import BaseModel

from ayul.core.config import get_settings
from ayul.infrastructure.health import check_all_dependencies

router = APIRouter(prefix="/health", tags=["Health"])


class LivenessResponse(BaseModel):
    status: str


class ReadinessResponse(BaseModel):
    status: str
    dependencies: dict[str, str]


@router.get("/live", response_model=LivenessResponse, summary="Liveness probe")
async def health_live() -> LivenessResponse:
    """Return 200 OK if the API process is running."""
    return LivenessResponse(status="ok")


@router.get("/ready", response_model=ReadinessResponse, summary="Readiness probe")
async def health_ready(response: Response) -> ReadinessResponse:
    """Verify PostgreSQL, Redis, and RabbitMQ are reachable."""
    settings = get_settings()
    deps = await check_all_dependencies(settings)
    all_ok = all(value == "ok" for value in deps.values())
    if not all_ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return ReadinessResponse(status="ok" if all_ok else "degraded", dependencies=deps)
