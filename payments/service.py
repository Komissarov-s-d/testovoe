import hashlib
import json
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from payments.database import sessions
from payments.models import OutboxEvent, Payment
from payments.schemas import PaymentCreate


# Такой ключ уже использовали для платежа с другими параметрами.
class IdempotencyConflict(Exception):
    pass


# Записываем платёж и первое событие outbox в одной транзакции.
async def create_payment(payload: PaymentCreate, idempotency_key: str) -> Payment:
    canonical_payload = json.dumps(payload.model_dump(mode="json"), sort_keys=True)
    request_hash = hashlib.sha256(canonical_payload.encode()).hexdigest()

    statement = (
        insert(Payment)
        .values(
            amount=payload.amount,
            currency=payload.currency,
            description=payload.description,
            payment_metadata=payload.metadata,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            webhook_url=str(payload.webhook_url),
        )
        .on_conflict_do_nothing(index_elements=[Payment.idempotency_key])
        .returning(Payment)
    )
    async with sessions.begin() as session:
        created = await session.scalar(statement)
        if created is not None:
            session.add(OutboxEvent(payment_id=created.id, attempt=1))
            return created

        # Отдельный SELECT видит платёж, который уже записал параллельный запрос.
        query = select(Payment).where(Payment.idempotency_key == idempotency_key)
        existing = (await session.scalars(query)).one()
        if existing.request_hash != request_hash:
            raise IdempotencyConflict(
                "Idempotency key already used with a different payload"
            )
        return existing


# Читаем платёж по ID.
async def find_payment(payment_id: UUID) -> Payment | None:
    async with sessions() as session:
        return await session.get(Payment, payment_id)
