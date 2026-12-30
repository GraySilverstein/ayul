"""Transactional outbox publisher using SKIP LOCKED and RabbitMQ publisher confirms."""

from __future__ import annotations

import json
import uuid

import aio_pika
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.core.config import Settings
from ayul.infrastructure.database import utc_now
from ayul.infrastructure.models import OutboxEvent, OutboxStatus

OUTBOX_QUEUE_NAME = "ayul.scan.events"


async def publish_pending_outbox_events(
    *,
    session: AsyncSession,
    settings: Settings,
    batch_size: int = 20,
) -> dict[str, int]:
    """Poll pending outbox events with SKIP LOCKED and publish to RabbitMQ.

    Uses persistent messages, durable queue, and publisher confirmations.
    At-least-once delivery semantics apply; consumers must be idempotent.
    """
    events = (
        await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.status == OutboxStatus.PENDING)
            .order_by(OutboxEvent.created_at.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
    ).scalars().all()

    if not events:
        return {"published": 0, "failed": 0}

    published = 0
    failed = 0

    try:
        connection = await aio_pika.connect_robust(settings.rabbitmq_url, timeout=5)
    except Exception as exc:
        now = utc_now()
        for event in events:
            event.retry_count += 1
            event.locked_at = now
            event.last_error = f"RabbitMQ connection failed: {exc}"
            if event.retry_count >= event.max_retries:
                event.status = OutboxStatus.FAILED
            failed += 1
        await session.commit()
        return {"published": 0, "failed": failed}

    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        await channel.declare_queue(OUTBOX_QUEUE_NAME, durable=True)

        for event in events:
            try:
                body = json.dumps(
                    {
                        "event_id": str(event.id),
                        "event_type": event.event_type,
                        "aggregate_type": event.aggregate_type,
                        "aggregate_id": str(event.aggregate_id),
                        "payload": event.payload,
                    }
                ).encode("utf-8")
                message = aio_pika.Message(
                    body=body,
                    message_id=str(event.id),
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    content_type="application/json",
                )
                await channel.default_exchange.publish(
                    message, routing_key=OUTBOX_QUEUE_NAME, mandatory=True
                )
                event.status = OutboxStatus.PUBLISHED
                event.published_at = utc_now()
                event.last_error = None
                published += 1
            except Exception as exc:
                event.retry_count += 1
                event.last_error = str(exc)
                if event.retry_count >= event.max_retries:
                    event.status = OutboxStatus.FAILED
                failed += 1

    await session.commit()
    return {"published": published, "failed": failed}


def create_processing_event_id() -> uuid.UUID:
    return uuid.uuid4()
