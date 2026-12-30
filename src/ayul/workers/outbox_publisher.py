"""Leased transactional outbox publisher using SKIP LOCKED and RabbitMQ confirms."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import timedelta

import aio_pika
from prometheus_client import Counter
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ayul.core.config import Settings
from ayul.infrastructure.database import utc_now
from ayul.infrastructure.models import OutboxEvent, OutboxStatus

OUTBOX_QUEUE_NAME = "ayul.scan.events"

OUTBOX_PUBLISHED_COUNTER = Counter(
    "ayul_outbox_published_total",
    "Total outbox events confirmed by RabbitMQ",
)
OUTBOX_FAILED_COUNTER = Counter(
    "ayul_outbox_failed_total",
    "Total outbox publish attempts that failed",
)


@dataclass(frozen=True)
class _ClaimedEvent:
    id: uuid.UUID
    event_type: str
    aggregate_type: str
    aggregate_id: uuid.UUID
    payload: dict
    retry_count: int
    max_retries: int


async def publish_pending_outbox_events(
    *,
    session: AsyncSession,
    settings: Settings,
    batch_size: int = 20,
) -> dict[str, int]:
    """Claim pending/expired-lease outbox events, release DB locks, publish to RabbitMQ, then finalize.

    At-least-once delivery semantics apply; consumers must deduplicate using event_id / idempotency_key.
    """
    now = utc_now()
    lease_cutoff = now - timedelta(seconds=settings.outbox_lease_seconds)

    # Phase 1: short transaction to lease events using FOR UPDATE SKIP LOCKED
    rows = (
        await session.execute(
            select(OutboxEvent)
            .where(
                OutboxEvent.status == OutboxStatus.PENDING,
                or_(OutboxEvent.locked_at.is_(None), OutboxEvent.locked_at < lease_cutoff),
            )
            .order_by(OutboxEvent.created_at.asc())
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        )
    ).scalars().all()

    if not rows:
        return {"published": 0, "failed": 0}

    claimed: list[_ClaimedEvent] = []
    for row in rows:
        row.locked_at = now
        claimed.append(
            _ClaimedEvent(
                id=row.id,
                event_type=row.event_type,
                aggregate_type=row.aggregate_type,
                aggregate_id=row.aggregate_id,
                payload=dict(row.payload),
                retry_count=row.retry_count,
                max_retries=row.max_retries,
            )
        )
    await session.commit()

    # Phase 2: network publish with NO database row locks held
    succeeded_ids: list[uuid.UUID] = []
    failed_items: list[tuple[_ClaimedEvent, str]] = []

    try:
        connection = await aio_pika.connect_robust(settings.rabbitmq_url, timeout=5)
    except Exception as exc:
        err = f"RabbitMQ connection failed: {exc}"
        for ev in claimed:
            failed_items.append((ev, err))
    else:
        async with connection:
            channel = await connection.channel(publisher_confirms=True)
            await channel.declare_queue(OUTBOX_QUEUE_NAME, durable=True)
            for ev in claimed:
                try:
                    body = json.dumps(
                        {
                            "event_id": str(ev.id),
                            "event_type": ev.event_type,
                            "aggregate_type": ev.aggregate_type,
                            "aggregate_id": str(ev.aggregate_id),
                            "payload": ev.payload,
                        }
                    ).encode("utf-8")
                    message = aio_pika.Message(
                        body=body,
                        message_id=str(ev.id),
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        content_type="application/json",
                    )
                    await channel.default_exchange.publish(
                        message, routing_key=OUTBOX_QUEUE_NAME, mandatory=True
                    )
                    succeeded_ids.append(ev.id)
                except Exception as exc:
                    failed_items.append((ev, str(exc)))

    # Phase 3: short transaction to record broker confirmations or retry metadata
    done_at = utc_now()
    if succeeded_ids:
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_(succeeded_ids))
            .values(
                status=OutboxStatus.PUBLISHED,
                published_at=done_at,
                locked_at=None,
                last_error=None,
            )
        )
        OUTBOX_PUBLISHED_COUNTER.inc(len(succeeded_ids))

    for ev, err in failed_items:
        new_retry = ev.retry_count + 1
        new_status = OutboxStatus.FAILED if new_retry >= ev.max_retries else OutboxStatus.PENDING
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id == ev.id)
            .values(
                status=new_status,
                retry_count=new_retry,
                locked_at=None,
                last_error=err[:1000],
            )
        )
    if failed_items:
        OUTBOX_FAILED_COUNTER.inc(len(failed_items))

    await session.commit()
    return {"published": len(succeeded_ids), "failed": len(failed_items)}
