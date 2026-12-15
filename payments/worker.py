import asyncio
import logging
import signal

import httpx
from faststream import AckPolicy
from faststream.rabbit import Channel, RabbitBroker
from faststream.rabbit.annotations import RabbitMessage
from faststream.rabbit.message import RabbitMessage as IncomingRabbitMessage
from pydantic import ValidationError

from payments.broker import NEW_QUEUE, PAYMENTS_EXCHANGE, declare_dead_letter_queue
from payments.database import engine
from payments.domain import MAX_ATTEMPTS, retry_delay
from payments.outbox import run_outbox
from payments.processing import JobDisposition, process_payment
from payments.schemas import PaymentJob
from payments.settings import WorkerSettings

logger = logging.getLogger(__name__)


# Передаём сырое тело сообщения, чтобы проверять JSON в обработчике.
async def read_raw_body(message: IncomingRabbitMessage) -> bytes:
    return message.body


# Разбираем сообщение и подтверждаем его только после завершения транзакций.
async def handle_delivery(
    message: IncomingRabbitMessage, client: httpx.AsyncClient
) -> None:
    try:
        job = PaymentJob.model_validate_json(message.body)
    except ValidationError:
        logger.warning("Invalid payment job, message_id=%s", message.message_id)
        await message.reject()
        return

    try:
        disposition = await process_payment(job, client)
    except Exception:
        redeliveries: object = message.headers.get("x-delivery-count")
        delivery_attempt = 1
        if isinstance(redeliveries, int):
            delivery_attempt += redeliveries
        logger.exception(
            "Payment job failed, payment_id=%s, delivery_attempt=%s",
            job.payment_id,
            delivery_attempt,
        )
        requeue = delivery_attempt < MAX_ATTEMPTS
        if requeue:
            await asyncio.sleep(retry_delay(delivery_attempt))
        await message.reject(requeue=requeue)
        return

    if disposition is JobDisposition.DEAD_LETTER:
        await message.reject()
        return
    await message.ack()


# Запускаем consumer и публикацию событий из outbox.
async def run_worker() -> None:
    broker = RabbitBroker(
        WorkerSettings().rabbitmq_url,
        default_channel=Channel(
            prefetch_count=1,
            publisher_confirms=True,
            on_return_raises=True,
        ),
        graceful_timeout=15,
    )

    async with httpx.AsyncClient(follow_redirects=False, trust_env=False) as client:

        @broker.subscriber(
            NEW_QUEUE,
            exchange=PAYMENTS_EXCHANGE,
            ack_policy=AckPolicy.MANUAL,
            decoder=read_raw_body,
        )
        async def handle_payment(message: RabbitMessage) -> None:
            # Передаём обработчику общий HTTP-клиент для webhook.
            await handle_delivery(message, client)

        try:
            async with broker:
                await declare_dead_letter_queue(broker)
                await broker.start()
                await run_outbox(broker)
        finally:
            await engine.dispose()


# Настраиваем логи и даём воркеру завершиться по SIGTERM.
async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)

    task = asyncio.create_task(run_worker())
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await task
    except asyncio.CancelledError:
        pass
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


if __name__ == "__main__":
    asyncio.run(main())
