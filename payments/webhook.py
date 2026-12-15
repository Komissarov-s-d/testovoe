import asyncio

import httpx

from payments.schemas import PaymentProcessed

WEBHOOK_TIMEOUT = 5


# Отправляем результат платежа со стабильным ID события.
async def send_webhook(
    client: httpx.AsyncClient, url: str, event: PaymentProcessed
) -> None:
    # В общий таймаут входит ожидание заголовков ответа.
    async with asyncio.timeout(WEBHOOK_TIMEOUT):
        async with client.stream(
            "POST",
            url,
            json=event.model_dump(mode="json"),
            headers={"Idempotency-Key": event.event_id},
        ) as response:
            response.raise_for_status()
