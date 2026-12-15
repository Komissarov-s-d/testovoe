from enum import StrEnum
from math import pow

MAX_ATTEMPTS = 3


# Валюты, в которых можно создать платёж.
class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


# Статусы обработки платежа.
class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


# Удваиваем паузу после каждой неудачной попытки.
def retry_delay(attempt: int) -> float:
    return pow(2, attempt - 1)
