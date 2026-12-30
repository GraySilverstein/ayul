"""Dedicated RabbitMQ consumer bridging ayul.scan.events to Celery tasks."""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any

import aio_pika
import structlog
from prometheus_client import Counter
from pydantic import BaseModel, Field

from ayul.core.config import get_settings
from ayul.observability.logging import configure_logging
from ayul.workers.celery_app import process_analysis, process_claimed_scan
from ayul.workers.outbox_publisher import OUTBOX_QUEUE_NAME

logger = structlog.get_logger(__name__)

DLQ_QUEUE_NAME = "ayul.scan.events.dlq"

CONSUMER_DISPATCHED_COUNTER = Counter(
    "ayul_event_consumer_dispatched_total",
    "Total events validated and dispatched to Celery",
)
CONSUMER_DLQ_COUNTER = Counter(
    "ayul_event_consumer_dlq_total",
    "Total malformed or unsupported events routed to DLQ",
)
CONSUMER_ERROR_COUNTER = Counter(
    "ayul_event_consumer_errors_total",
    "Total transient event dispatch errors",
)


class ScanClaimedPayload(BaseModel):
    scan_id: uuid.UUID
    job_id: uuid.UUID
    user_id: uuid.UUID | None = None
    idempotency_key: str = Field(..., min_length=1, max_length=128)


class AnalysisRequestedPayload(BaseModel):
    analysis_job_id: uuid.UUID
    user_id: uuid.UUID
    trigger_scan_id: uuid.UUID | None = None
    idempotency_key: str = Field(..., min_length=1, max_length=128)


class EventEnvelope(BaseModel):
    event_id: uuid.UUID
    event_type: str
    aggregate_type: str
    aggregate_id: uuid.UUID
    payload: dict[str, Any]


def parse_event_message(raw_body: bytes) -> EventEnvelope:
    """Parse and validate a raw JSON event message from ayul.scan.events."""
    data: Any = json.loads(raw_body.decode("utf-8"))
    return EventEnvelope.model_validate(data)


async def _send_to_dlq(channel: aio_pika.abc.AbstractChannel, raw_body: bytes, reason: str) -> None:
    """Publish an invalid/poison message to the durable dead-letter queue."""
    await channel.declare_queue(DLQ_QUEUE_NAME, durable=True)
    dlq_msg = aio_pika.Message(
        body=raw_body,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        content_type="application/json",
        headers={"x-dlq-reason": reason[:256]},
    )
    await channel.default_exchange.publish(dlq_msg, routing_key=DLQ_QUEUE_NAME)
    CONSUMER_DLQ_COUNTER.inc()


async def handle_event_message(
    message: aio_pika.abc.AbstractIncomingMessage,
    channel: aio_pika.abc.AbstractChannel,
) -> str:
    """Process one incoming RabbitMQ event message.

    Returns one of: 'dispatched', 'dlq', 'requeued'.
    """
    try:
        envelope = parse_event_message(message.body)
    except Exception as exc:
        logger.warning("event_consumer_malformed_message", error_type=type(exc).__name__)
        await _send_to_dlq(channel, message.body, f"validation_error: {type(exc).__name__}")
        await message.ack()
        return "dlq"

    if envelope.event_type == "scan.claimed":
        try:
            payload = ScanClaimedPayload.model_validate(envelope.payload)
        except Exception as exc:
            await _send_to_dlq(channel, message.body, f"invalid_scan_payload: {type(exc).__name__}")
            await message.ack()
            return "dlq"
        try:
            process_claimed_scan.delay(
                str(payload.scan_id),
                str(payload.job_id),
                payload.idempotency_key,
            )
        except Exception as exc:
            CONSUMER_ERROR_COUNTER.inc()
            logger.error(
                "event_consumer_dispatch_failed",
                event_id=str(envelope.event_id),
                event_type=envelope.event_type,
                error_type=type(exc).__name__,
            )
            await message.nack(requeue=True)
            return "requeued"
        CONSUMER_DISPATCHED_COUNTER.inc()
        logger.info(
            "event_consumer_dispatched",
            event_id=str(envelope.event_id),
            event_type=envelope.event_type,
            scan_id=str(payload.scan_id),
            job_id=str(payload.job_id),
        )
        await message.ack()
        return "dispatched"

    if envelope.event_type == "longitudinal.analysis.requested":
        try:
            payload_a = AnalysisRequestedPayload.model_validate(envelope.payload)
        except Exception as exc:
            await _send_to_dlq(
                channel, message.body, f"invalid_analysis_payload: {type(exc).__name__}"
            )
            await message.ack()
            return "dlq"
        try:
            process_analysis.delay(
                str(payload_a.analysis_job_id),
                str(payload_a.user_id),
                str(payload_a.trigger_scan_id) if payload_a.trigger_scan_id else None,
                payload_a.idempotency_key,
            )
        except Exception as exc:
            CONSUMER_ERROR_COUNTER.inc()
            logger.error(
                "event_consumer_dispatch_failed",
                event_id=str(envelope.event_id),
                event_type=envelope.event_type,
                error_type=type(exc).__name__,
            )
            await message.nack(requeue=True)
            return "requeued"
        CONSUMER_DISPATCHED_COUNTER.inc()
        logger.info(
            "event_consumer_dispatched",
            event_id=str(envelope.event_id),
            event_type=envelope.event_type,
            analysis_job_id=str(payload_a.analysis_job_id),
            user_id=str(payload_a.user_id),
        )
        await message.ack()
        return "dispatched"

    logger.warning("event_consumer_unsupported_type", event_type=envelope.event_type)
    await _send_to_dlq(channel, message.body, f"unsupported_event_type: {envelope.event_type}")
    await message.ack()
    return "dlq"


async def run_consumer() -> None:
    """Run the continuous RabbitMQ consumer loop for ayul.scan.events."""
    settings = get_settings()
    configure_logging(settings.log_level)
    logger.info("event_consumer_starting", queue=OUTBOX_QUEUE_NAME, dlq=DLQ_QUEUE_NAME)

    connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        await channel.set_qos(prefetch_count=10)
        await channel.declare_queue(DLQ_QUEUE_NAME, durable=True)
        queue = await channel.declare_queue(OUTBOX_QUEUE_NAME, durable=True)

        async with queue.iterator() as queue_iter:
            async for message in queue_iter:
                await handle_event_message(message, channel)


if __name__ == "__main__":
    asyncio.run(run_consumer())
