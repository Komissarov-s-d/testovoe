import logging
from datetime import UTC, datetime, timedelta
from enum import Enum, auto
from uuid import UUID

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from payments.database import sessions
from payments.domain import MAX_ATTEMPTS, Currency, PaymentStatus, retry_delay
from payments.gateway import process_with_gateway
from payments.models import OutboxEvent, Payment
from payments.schemas import PaymentJob, PaymentProcessed
from payments.webhook import send_webhook

logger = logging.getLogger(__name__)


# Что consumer должен сделать с сообщением после обработки.
class JobDisposition(Enum):
    ACKNOWLEDGE = auto()
    DEAD_LETTER = auto()


# Фиксируем результат шлюза один раз под блокировкой платежа.
async def record_gateway_result(payment_id: UUID) -> None:
    async with sessions.begin() as session:
        payment = await session.get(Payment, payment_id, with_for_update=True)
        if payment is None or payment.status != PaymentStatus.PENDING:
            return

        payment.status = await process_with_gateway()
        payment.processed_at = datetime.now(UTC)


# Сохраняем ошибку доставки и планируем повтор в той же транзакции.
def record_webhook_failure(session: AsyncSession, payment: Payment) -> JobDisposition:
    now = datetime.now(UTC)
    failed_attempt = payment.webhook_attempt
    if failed_attempt >= MAX_ATTEMPTS:
        payment.webhook_failed_at = now
        return JobDisposition.DEAD_LETTER

    payment.webhook_attempt += 1
    session.add(
        OutboxEvent(
            payment_id=payment.id,
            attempt=payment.webhook_attempt,
            available_at=now + timedelta(seconds=retry_delay(failed_attempt)),
        )
    )
    return JobDisposition.ACKNOWLEDGE


# Проверяем состояние платежа и отправляем webhook для текущей попытки.
async def deliver_payment_webhook(
    job: PaymentJob, client: httpx.AsyncClient
) -> JobDisposition:
    async with sessions.begin() as session:
        payment = await session.get(Payment, job.payment_id, with_for_update=True)
        if payment is None:
            logger.warning(
                "Payment %s referenced by a job was not found", job.payment_id
            )
            return JobDisposition.DEAD_LETTER

        if (
            job.attempt != payment.webhook_attempt
            or payment.webhook_delivered_at is not None
        ):
            return JobDisposition.ACKNOWLEDGE
        if payment.webhook_failed_at is not None:
            return JobDisposition.DEAD_LETTER

        processed_at = payment.processed_at
        if processed_at is None:
            raise RuntimeError(f"Payment {payment.id} has no processing timestamp")

        event = PaymentProcessed(
            event_id=f"payment.processed:{payment.id}",
            payment_id=payment.id,
            status=PaymentStatus(payment.status),
            amount=payment.amount,
            currency=Currency(payment.currency),
            metadata=payment.payment_metadata,
            processed_at=processed_at,
        )
        try:
            await send_webhook(client, payment.webhook_url, event)
        except (httpx.HTTPError, TimeoutError) as error:
            logger.warning(
                "Webhook attempt %s/%s failed for payment %s (%s)",
                job.attempt,
                MAX_ATTEMPTS,
                payment.id,
                type(error).__name__,
            )
            return record_webhook_failure(session, payment)

        payment.webhook_delivered_at = datetime.now(UTC)
        return JobDisposition.ACKNOWLEDGE


# На первой попытке коммитим результат шлюза перед уведомлением клиента.
async def process_payment(job: PaymentJob, client: httpx.AsyncClient) -> JobDisposition:
    if job.attempt == 1:
        await record_gateway_result(job.payment_id)
    return await deliver_payment_webhook(job, client)
