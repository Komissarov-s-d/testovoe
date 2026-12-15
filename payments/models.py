from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from pydantic import JsonValue
from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from payments.domain import MAX_ATTEMPTS, PaymentStatus


# Базовый класс моделей SQLAlchemy.
class Base(DeclarativeBase):
    pass


# Модель платежа в PostgreSQL.
class Payment(Base):
    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint("amount > 0", name="ck_payments_positive_amount"),
        CheckConstraint(
            "currency IN ('RUB', 'USD', 'EUR')", name="ck_payments_currency"
        ),
        CheckConstraint(
            "status IN ('pending', 'succeeded', 'failed')", name="ck_payments_status"
        ),
        CheckConstraint(
            f"webhook_attempt BETWEEN 1 AND {MAX_ATTEMPTS}",
            name="ck_payments_webhook_attempt",
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2))
    currency: Mapped[str] = mapped_column(String(3))
    description: Mapped[str] = mapped_column(String(1000))
    payment_metadata: Mapped[dict[str, JsonValue]] = mapped_column("metadata", JSONB)
    status: Mapped[str] = mapped_column(
        String(10), server_default=PaymentStatus.PENDING
    )
    idempotency_key: Mapped[str] = mapped_column(String(255))
    request_hash: Mapped[str] = mapped_column(String(64))
    webhook_url: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    webhook_attempt: Mapped[int] = mapped_column(server_default="1")
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    webhook_failed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


# Запись о событии, которое нужно опубликовать в RabbitMQ.
class OutboxEvent(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        UniqueConstraint("payment_id", "attempt", name="uq_outbox_payment_attempt"),
        CheckConstraint(
            f"attempt BETWEEN 1 AND {MAX_ATTEMPTS}", name="ck_outbox_attempt"
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"))
    attempt: Mapped[int] = mapped_column()
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


Index(
    "ix_outbox_ready",
    OutboxEvent.available_at,
    OutboxEvent.id,
    postgresql_where=OutboxEvent.published_at.is_(None),
)
