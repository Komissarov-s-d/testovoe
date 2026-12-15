import asyncio
import logging
from datetime import UTC, datetime

from faststream.rabbit import RabbitBroker
from sqlalchemy import func, select

from payments.broker import publish_payment_job
from payments.database import sessions
from payments.models import OutboxEvent
from payments.schemas import PaymentJob

logger = logging.getLogger(__name__)


# Берём готовую запись и отмечаем её после подтверждения RabbitMQ.
async def publish_next_event(broker: RabbitBroker) -> bool:
    query = (
        select(OutboxEvent)
        .where(
            OutboxEvent.published_at.is_(None),
            OutboxEvent.available_at <= func.now(),
        )
        .order_by(OutboxEvent.available_at, OutboxEvent.id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    async with sessions.begin() as session:
        event = await session.scalar(query)
        if event is None:
            return False

        job = PaymentJob(payment_id=event.payment_id, attempt=event.attempt)
        await publish_payment_job(broker, job, event.id)
        event.published_at = datetime.now(UTC)
        return True


# Читаем outbox и повторяем публикацию после сбоя.
async def run_outbox(broker: RabbitBroker) -> None:
    while True:
        try:
            published = await publish_next_event(broker)
        except Exception:
            logger.exception("Outbox publication failed, retrying in 1 second")
            await asyncio.sleep(1)
            continue

        if not published:
            await asyncio.sleep(0.25)
