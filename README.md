# Асинхронный процессинг платежей

FastAPI принимает платежи и сохраняет их в PostgreSQL. Один обработчик FastStream читает очередь RabbitMQ, вызывает эмулятор шлюза и отправляет результат клиенту по HTTP.

## Запуск

Нужны Docker и Docker Compose v2. Распакуйте проект в каталог с латинскими символами в пути для совместимости с Docker BuildKit.

```bash
docker compose up --build --wait
```

Контейнер `migrate` один раз выполняет `alembic upgrade head`. API запускается после миграции, а consumer дополнительно ждёт готовности RabbitMQ. Compose хранит данные PostgreSQL и RabbitMQ в именованных томах.

| Сервис | Адрес или настройка |
| --- | --- |
| HTTP API | `http://localhost:8000`, порт задаётся через `API_PORT` |
| API-ключ | `local-api-key`, значение задаётся через `API_KEY` |
| RabbitMQ Management | `http://localhost:15672`, порт задаётся через `RABBITMQ_UI_PORT` |
| Вход в RabbitMQ Management | `payments` / `payments` |

Compose предназначен для локальной проверки. Consumer принимает URL обратного вызова от клиентов, которым выдали API-ключ. HTTP-редиректы отключены, общий таймаут запроса составляет 5 секунд.

## Пример API

Запустите локальный приёмник webhook в той же сети Docker.

```bash
docker compose run --rm --no-deps --name payment-webhook consumer python -m tests.webhook_receiver
```

В другом терминале создайте платёж.

```bash
curl -i http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: local-api-key' \
  -H 'Idempotency-Key: demo-order-42' \
  -H 'Content-Type: application/json' \
  -d '{
    "amount": "1250.50",
    "currency": "RUB",
    "description": "Оплата заказа №42",
    "metadata": {"order_id": "42"},
    "webhook_url": "http://payment-webhook:8080/ok"
  }'
```

API возвращает `202 Accepted` и заголовок `Location` со ссылкой на платёж.

```json
{
  "payment_id": "9e922770-cb24-44da-a9ee-83ca39da7908",
  "status": "pending",
  "created_at": "2026-12-15T10:00:00Z"
}
```

Подставьте ID из ответа.

```bash
curl http://localhost:8000/api/v1/payments/9e922770-cb24-44da-a9ee-83ca39da7908 \
  -H 'X-API-Key: local-api-key'
```

| Случай | Результат |
| --- | --- |
| Повторный POST с тем же ключом и тем же нормализованным телом | `202`, прежний ID, дата создания и текущий статус |
| Тот же ключ с другими данными | `409 Conflict` |
| Неизвестный платёж | `404 Not Found` |
| Отсутствующий или неверный API-ключ | `401 Unauthorized` |
| Некорректное тело или отсутствующий `Idempotency-Key` | `422 Unprocessable Entity` |

Передавайте `amount` строкой, например `"1250.50"`. Сумма должна быть положительной, с точностью до двух знаков после запятой и максимум 18 цифрами. Если передать сумму JSON-числом без кавычек, API вернёт `422`. В ответах и webhook сумма также передаётся строкой. Метаданные принимают JSON-объект. Схема API доступна по `GET /openapi.json` с тем же заголовком `X-API-Key`.

## Обработка и гарантии доставки

1. **Создание.** API передаёт запрос в `payments/service.py`. Сервис вставляет строки в `payments` и `outbox` в одной транзакции. Уникальный индекс и `INSERT … ON CONFLICT DO NOTHING` сериализуют конкурирующие запросы с одним ключом. Хеш нормализованного тела позволяет вернуть `409` при переиспользовании ключа для другого платежа.
2. **Публикация.** Цикл outbox запускается в процессе consumer. Он выбирает готовые события с `FOR UPDATE SKIP LOCKED` и публикует постоянные сообщения через exchange `payments` в очередь `payments.new`. Дата публикации записывается только после publisher confirm. Режим `mandatory` превращает отсутствие маршрута в ошибку, а запись остаётся доступной для следующего прохода.
3. **Шлюз.** Consumer блокирует строку платежа на время симуляции. Через 2–5 секунд эмулятор возвращает `succeeded` в 90% случаев или `failed` в 10%. Consumer фиксирует результат и `processed_at` до отправки webhook. Оба исхода запускают уведомление. При повторной доставке consumer читает уже сохранённое решение шлюза. Запланированные повторы webhook сразу переходят к доставке уведомления.
4. **Webhook.** Consumer отправляет событие `payment.processed` с ID, суммой, валютой, статусом, метаданными и временем обработки. Тело и заголовок `Idempotency-Key` содержат один и тот же идентификатор события для всех попыток. Любой ответ вне 2xx, ошибка соединения или таймаут запускают повтор. Первая попытка выполняется сразу, вторая через 1 секунду, третья ещё через 2 секунды. Следующая попытка записывается в outbox в той же транзакции, что и обновление счётчика. Consumer подтверждает текущую доставку после коммита, а в течение задержки может обрабатывать другие платежи.
5. **DLQ.** После трёх ошибок webhook consumer фиксирует `webhook_failed_at` и отклоняет сообщение. RabbitMQ маршрутизирует его через `payments.dlx` в `payments.dead`. Основная quorum-очередь использует доставку в DLQ с подтверждением. Невалидные сообщения сразу уходят в DLQ. Неожиданная ошибка обработки вызывает ограниченную повторную доставку RabbitMQ с паузами 1 и 2 секунды. `webhook_delivered_at` и `webhook_failed_at` описывают доставку уведомления, а `status` описывает результат шлюза.

Доставка событий и webhook имеет семантику **at least once**. При сбое после подтверждения RabbitMQ, но до коммита outbox сообщение может прийти повторно. Номер попытки и состояние под блокировкой строки защищают от повторной обработки уже завершённых шагов. Если получатель принял webhook, а worker потерял ответ или завершился до коммита, получатель может увидеть тот же webhook снова. Он может дедуплицировать событие по `event_id`.

Приёмник из примера отвечает `204` на `/ok`, дважды отвечает `503` на `/retry` перед успешным ответом и всегда отвечает `503` на `/fail`. Для проверки повторов укажите соответствующий путь и новый `Idempotency-Key`. Очередь `payments.dead` видна в RabbitMQ Management.

## Проверки

```bash
docker compose run --rm --no-deps -e API_KEY="${API_KEY:-local-api-key}" consumer python -m tests.smoke
docker compose run --rm --no-deps migrate alembic check
docker compose logs -f consumer
```

Smoke-тест проверяет авторизацию, валидацию, сохранение копеек для большой суммы, восемь одновременных запросов с одним ключом, восстановление доставки webhook и интервалы повторов. Отдельные сценарии проверяют дубликат сообщения из RabbitMQ и попадание в DLQ после исчерпания попыток или при невалидном JSON. Запускайте его на локальном стенде без параллельных тестовых платежей.

Для статических проверок установите инструменты в отдельное окружение Python 3.12.

```bash
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt
isort --check-only payments migrations tests
black --check payments migrations tests
ruff check payments migrations tests
mypy
pip-audit --disable-pip --no-deps -r requirements.txt
```

Mypy проверяет приложение, миграции и тесты в строгом режиме. Pip-audit сверяет зафиксированные зависимости приложения с базой известных уязвимостей.

Остановка с сохранением данных.

```bash
docker compose down
```

## Структура

| Файлы | Ответственность |
| --- | --- |
| `payments/api.py`, `payments/schemas.py` | HTTP-контракт, авторизация и форматы сообщений |
| `payments/service.py` | Идемпотентное создание и чтение платежей |
| `payments/domain.py`, `payments/models.py`, `migrations/` | Типы платежей, интервалы повторов и схема хранения |
| `payments/processing.py` | Фиксация результата шлюза, доставка webhook и запись повторов |
| `payments/worker.py`, `payments/broker.py` | Подписчик, команды подтверждения и настройки RabbitMQ |
| `payments/outbox.py` | Выборка готовых событий и сохранение факта публикации |
| `payments/gateway.py`, `payments/webhook.py` | Эмулятор шлюза и HTTP-доставка |
