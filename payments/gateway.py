import asyncio
import random

from payments.domain import PaymentStatus


# Имитируем задержку шлюза и возвращаем результат платежа.
async def process_with_gateway() -> PaymentStatus:
    await asyncio.sleep(random.uniform(2, 5))
    if random.random() < 0.9:
        return PaymentStatus.SUCCEEDED
    return PaymentStatus.FAILED
