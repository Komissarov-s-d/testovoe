import asyncio
from uuid import UUID

from faststream.rabbit import QueueType, RabbitBroker, RabbitExchange, RabbitQueue
from pamqp.commands import Basic

from payments.domain import MAX_ATTEMPTS
from payments.schemas import PaymentJob

PAYMENTS_EXCHANGE = RabbitExchange("payments", durable=True)
DEAD_EXCHANGE = RabbitExchange("payments.dlx", durable=True)
PUBLISH_TIMEOUT = 5

DEAD_QUEUE = RabbitQueue("payments.dead", queue_type=QueueType.QUORUM, durable=True)
NEW_QUEUE = RabbitQueue(
    "payments.new",
    queue_type=QueueType.QUORUM,
    durable=True,
    arguments={
        "x-delivery-limit": MAX_ATTEMPTS - 1,
        "x-dead-letter-exchange": DEAD_EXCHANGE.name,
        "x-dead-letter-routing-key": DEAD_QUEUE.name,
        "x-dead-letter-strategy": "at-least-once",
        "x-overflow": "reject-publish",
    },
)


# Создаём DLQ и привязываем её к обменнику для ошибок.
async def declare_dead_letter_queue(broker: RabbitBroker) -> None:
    exchange = await broker.declare_exchange(DEAD_EXCHANGE)
    queue = await broker.declare_queue(DEAD_QUEUE)
    await queue.bind(exchange, routing_key=DEAD_QUEUE.name)


# Публикуем задание и проверяем подтверждение от RabbitMQ.
async def publish_payment_job(
    broker: RabbitBroker, job: PaymentJob, event_id: UUID
) -> None:
    # Общий таймаут включает ожидание переподключения канала.
    async with asyncio.timeout(PUBLISH_TIMEOUT):
        confirmation = await broker.publish(
            job.model_dump(mode="json"),
            exchange=PAYMENTS_EXCHANGE,
            routing_key=NEW_QUEUE.name,
            message_id=str(event_id),
            persist=True,
            mandatory=True,
        )
    if isinstance(confirmation, Basic.Ack):
        return

    raise RuntimeError(f"RabbitMQ did not confirm outbox event {event_id}")
