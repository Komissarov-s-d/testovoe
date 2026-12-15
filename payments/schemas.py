from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, JsonValue, field_validator

from payments.domain import MAX_ATTEMPTS, Currency, PaymentStatus


# Ищем нулевой символ во вложенных строках и ключах JSON.
def validate_json_strings(value: JsonValue) -> None:
    if isinstance(value, str) and "\x00" in value:
        raise ValueError("JSON strings cannot contain a NUL character")
    if isinstance(value, dict):
        for key, item in value.items():
            validate_json_strings(key)
            validate_json_strings(item)
    if isinstance(value, list):
        for item in value:
            validate_json_strings(item)


# Данные, которые клиент передаёт при создании платежа.
class PaymentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=2)
    currency: Currency
    description: str = Field(min_length=1, max_length=1000, pattern=r"^[^\x00]+$")
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    webhook_url: HttpUrl

    # Читаем сумму из строки, чтобы JSON-парсер не округлил копейки.
    @field_validator("amount", mode="before", json_schema_input_type=str)
    @classmethod
    def validate_amount_format(cls, amount: object) -> str:
        if isinstance(amount, str):
            return amount
        raise ValueError("Amount must be a decimal string, for example '1250.50'")

    # Приводим сумму к двум знакам после запятой.
    @field_validator("amount")
    @classmethod
    def normalize_amount(cls, amount: Decimal) -> Decimal:
        return amount.quantize(Decimal("0.01"))

    # Отсекаем строки, которые PostgreSQL не сохранит в JSONB.
    @field_validator("metadata")
    @classmethod
    def validate_metadata(cls, metadata: dict[str, JsonValue]) -> dict[str, JsonValue]:
        validate_json_strings(metadata)
        return metadata

    # Проверяем, что в адресе webhook нет учётных данных и фрагмента.
    @field_validator("webhook_url")
    @classmethod
    def validate_webhook_url(cls, url: HttpUrl) -> HttpUrl:
        if (
            url.username is not None
            or url.password is not None
            or url.fragment is not None
        ):
            raise ValueError("Webhook URL must not contain credentials or a fragment")
        return url


# Короткий ответ на запрос о создании платежа.
class PaymentAccepted(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    payment_id: UUID = Field(validation_alias="id")
    status: PaymentStatus
    created_at: datetime


# Полные данные платежа для GET-запроса.
class PaymentDetails(PaymentAccepted):
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, JsonValue] = Field(validation_alias="payment_metadata")
    idempotency_key: str
    webhook_url: str
    processed_at: datetime | None
    webhook_delivered_at: datetime | None
    webhook_failed_at: datetime | None


# Сообщение для consumer с ID платежа и номером попытки.
class PaymentJob(BaseModel):
    payment_id: UUID
    attempt: int = Field(ge=1, le=MAX_ATTEMPTS, strict=True)


# Данные о результате платежа для webhook.
class PaymentProcessed(BaseModel):
    event: str = "payment.processed"
    event_id: str
    payment_id: UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    metadata: dict[str, JsonValue]
    processed_at: datetime
