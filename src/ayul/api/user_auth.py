"""User authentication interface and explicit development adapter.

NOTE: X-Dev-User-ID is a DEVELOPMENT-ONLY adapter and must NEVER be treated
as secure production authentication. In production (APP_ENV=production), it
rejects all requests until a real JWT/OIDC provider is wired in.
"""

from __future__ import annotations

import uuid
from typing import Protocol

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.core.config import get_settings
from ayul.infrastructure.database import get_db_session
from ayul.infrastructure.models import User


class UserAuthenticator(Protocol):
    """Production authentication interface to be implemented by AYUL's IdP."""

    async def authenticate(self, authorization: str | None, session: AsyncSession) -> User: ...


async def get_current_user(
    x_dev_user_id: str | None = Header(default=None, alias="X-Dev-User-ID"),
    session: AsyncSession = Depends(get_db_session),
) -> User:
    """Resolve the authenticated AYUL user from verified credentials.

    Uses the explicit dev-only X-Dev-User-ID header when APP_ENV != 'production'.
    """
    settings = get_settings()
    if settings.app_env.lower() == "production":
        raise HTTPException(
            status_code=status.HTTP_501_NOT_IMPLEMENTED,
            detail="Production user authentication provider is not configured.",
        )

    if not x_dev_user_id:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing user authentication credentials.",
        )

    try:
        user_uuid = uuid.UUID(x_dev_user_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid user authentication credentials.",
        ) from exc

    result = await session.execute(select(User).where(User.id == user_uuid))
    user = result.scalar_one_or_none()
    if user is None or not user.is_active:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User not found or inactive.",
        )
    return user
