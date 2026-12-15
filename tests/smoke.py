import json
import os
import socket
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Thread
from time import monotonic, sleep
from typing import ClassVar
from uuid import uuid4

import httpx
from pydantic import JsonValue

from tests.webhook_receiver import WebhookServer

PAYMENTS = "/api/v1/payments"


# Проверяем работу сервиса через HTTP и RabbitMQ.
class PaymentSmokeTest(unittest.TestCase):
    receiver: ClassVar[WebhookServer]
    webhook_base_url: ClassVar[str]
    api: ClassVar[httpx.Client]
    rabbit: ClassVar[httpx.Client]

    # Запускаем приёмник webhook и создаём клиенты для API и RabbitMQ.
    @classmethod
    def setUpClass(cls) -> None:
        cls.receiver = WebhookServer()
        cls.addClassCleanup(cls.receiver.server_close)
        thread = Thread(target=cls.receiver.serve_forever, daemon=True)
        thread.start()
        cls.addClassCleanup(thread.join)
        cls.addClassCleanup(cls.receiver.shutdown)
        receiver_ip = socket.gethostbyname(socket.gethostname())
        cls.webhook_base_url = f"http://{receiver_ip}:{cls.receiver.server_port}"

        cls.api = httpx.Client(
            base_url="http://api:8000",
            headers={"X-API-Key": os.getenv("API_KEY", "local-api-key")},
        )
        cls.addClassCleanup(cls.api.close)
        cls.rabbit = httpx.Client(
            base_url="http://rabbitmq:15672",
            auth=("payments", "payments"),
        )
        cls.addClassCleanup(cls.rabbit.close)

    # Собираем тестовый платёж с нужным адресом webhook.
    def payload(self, webhook_path: str) -> dict[str, JsonValue]:
        return {
            "amount": "1250.50",
            "currency": "RUB",
            "description": "Smoke test",
            "metadata": {"order_id": "test-123"},
            "webhook_url": self.webhook_base_url + webhook_path,
        }

    # Создаём платёж и возвращаем его адрес для следующей проверки.
    def create_payment(self, webhook_path: str) -> str:
        response = self.api.post(
            PAYMENTS,
            json=self.payload(webhook_path),
            headers={"Idempotency-Key": str(uuid4())},
        )
        self.assertEqual(response.status_code, 202, response.text)
        return response.headers["Location"]

    # Публикуем сообщение напрямую, чтобы проверить поведение consumer.
    def publish_to_payment_queue(self, body: str) -> None:
        response = self.rabbit.post(
            "/api/exchanges/%2F/payments/publish",
            json={
                "properties": {"content_type": "application/json"},
                "routing_key": "payments.new",
                "payload": body,
                "payload_encoding": "string",
            },
        )
        self.assertTrue(response.raise_for_status().json()["routed"])

    # Ждём, пока нужное поле появится в ответе API.
    def wait_for_payment(self, location: str, field: str) -> dict[str, JsonValue]:
        deadline = monotonic() + 30
        while monotonic() < deadline:
            payment: dict[str, JsonValue] = (
                self.api.get(location).raise_for_status().json()
            )
            if payment[field] is not None:
                return payment
            sleep(0.25)
        self.fail(f"{field} was not set for {location}")

    # Считаем сообщения, которые сейчас лежат в DLQ.
    def dead_letter_count(self) -> int:
        response = self.rabbit.get("/api/queues/%2F/payments.dead").raise_for_status()
        messages_ready: int = response.json().get("messages_ready", 0)
        return messages_ready

    # Ждём появления нового сообщения в DLQ.
    def wait_for_dead_letter(self, initial_dead_letters: int) -> None:
        deadline = monotonic() + 15
        while monotonic() < deadline:
            if self.dead_letter_count() > initial_dead_letters:
                return
            sleep(0.5)
        self.fail("RabbitMQ did not deliver the message to payments.dead")

    # Проверяем паузы и одинаковые данные во всех попытках.
    def assert_webhook_attempts(self, path: str, payment: dict[str, JsonValue]) -> None:
        calls = self.receiver.calls[path]
        self.assertEqual(len(calls), 3)
        first, second, third = calls
        self.assertGreaterEqual(second[0] - first[0], 0.9)
        self.assertGreaterEqual(third[0] - second[0], 1.9)
        for _, event_id, event in calls:
            self.assertEqual(event_id, first[1])
            self.assertEqual(event, first[2])
            self.assertEqual(event["event_id"], event_id)
            self.assertEqual(event["payment_id"], payment["payment_id"])
            self.assertEqual(event["status"], payment["status"])
            self.assertEqual(event["processed_at"], payment["processed_at"])

    # Проверяем авторизацию, валидацию и ответ на неизвестный ID.
    def test_api_contract(self) -> None:
        with httpx.Client(base_url="http://api:8000") as anonymous:
            response = anonymous.post(
                PAYMENTS,
                json=self.payload("/ok"),
                headers={"Idempotency-Key": "no-auth"},
            )
            self.assertEqual(response.status_code, 401)
            self.assertEqual(anonymous.get(f"{PAYMENTS}/{uuid4()}").status_code, 401)
            self.assertEqual(anonymous.get("/openapi.json").status_code, 401)
        self.assertEqual(self.api.get(f"{PAYMENTS}/{uuid4()}").status_code, 404)
        self.assertEqual(
            self.api.post(PAYMENTS, json=self.payload("/ok")).status_code, 422
        )
        invalid = self.payload("/ok")
        invalid["amount"] = "0.001"
        response = self.api.post(
            PAYMENTS, json=invalid, headers={"Idempotency-Key": str(uuid4())}
        )
        self.assertEqual(response.status_code, 422)

        invalid = self.payload("/ok")
        invalid["metadata"] = {"order": {"name": "a\x00b"}}
        response = self.api.post(
            PAYMENTS, json=invalid, headers={"Idempotency-Key": str(uuid4())}
        )
        self.assertEqual(response.status_code, 422)

    # Проверяем, что большая сумма сохраняет копейки в базе и webhook.
    def test_decimal_amount_preserves_cents(self) -> None:
        amount = "1234567890123456.01"
        path = "/decimal"
        headers = {"Idempotency-Key": str(uuid4())}
        payload = {**self.payload(path), "amount": amount}

        schema = self.api.get("/openapi.json").raise_for_status().json()
        amount_schema = schema["components"]["schemas"]["PaymentCreate"]["properties"][
            "amount"
        ]
        self.assertEqual(amount_schema["type"], "string")

        for numeric_amount in (amount, "1e309"):
            body = json.dumps(payload).replace(f'"{amount}"', numeric_amount, 1)
            response = self.api.post(
                PAYMENTS,
                content=body,
                headers={**headers, "Content-Type": "application/json"},
            )
            self.assertEqual(response.status_code, 422, response.text)

        response = self.api.post(PAYMENTS, json=payload, headers=headers)
        self.assertEqual(response.status_code, 202, response.text)

        payment = self.wait_for_payment(
            response.headers["Location"], "webhook_delivered_at"
        )
        self.assertEqual(payment["amount"], amount)

        calls = self.receiver.calls[path]
        self.assertEqual(len(calls), 1)
        _, _, event = calls[0]
        self.assertEqual(event["amount"], amount)

    # Проверяем один ID при гонке запросов и доставку webhook после двух ошибок.
    def test_concurrent_idempotency_and_webhook_recovery(self) -> None:
        headers = {"Idempotency-Key": str(uuid4())}
        payload = self.payload("/retry")

        # Отправляем тот же запрос с общим ключом.
        def submit() -> httpx.Response:
            return self.api.post(PAYMENTS, json=payload, headers=headers)

        with ThreadPoolExecutor(max_workers=8) as pool:
            requests = [pool.submit(submit) for _ in range(8)]
            responses = [request.result() for request in requests]

        ids = set()
        for response in responses:
            self.assertEqual(response.status_code, 202, response.text)
            ids.add(response.json()["payment_id"])
        self.assertEqual(len(ids), 1)
        location = responses[0].headers["Location"]

        conflict = self.api.post(
            PAYMENTS, json={**payload, "amount": "99.00"}, headers=headers
        )
        self.assertEqual(conflict.status_code, 409)
        payment = self.wait_for_payment(location, "webhook_delivered_at")
        self.assertEqual(payment["amount"], "1250.50")
        self.assertIsNone(payment["webhook_failed_at"])
        self.assertIn(payment["status"], ("succeeded", "failed"))
        self.assert_webhook_attempts("/retry", payment)

    # Проверяем переход в DLQ после трёх ошибок webhook.
    def test_retry_exhaustion_routes_to_dlq(self) -> None:
        initial_dead_letters = self.dead_letter_count()
        location = self.create_payment("/fail")
        payment = self.wait_for_payment(location, "webhook_failed_at")
        self.assertIn(payment["status"], ("succeeded", "failed"))
        self.assertIsNone(payment["webhook_delivered_at"])
        self.assert_webhook_attempts("/fail", payment)

        self.wait_for_dead_letter(initial_dead_letters)

    # Проверяем, что повтор сообщения не приводит к ещё одному webhook.
    def test_replayed_message_is_idempotent(self) -> None:
        path = "/replayed"
        location = self.create_payment(path)
        original = self.wait_for_payment(location, "webhook_delivered_at")
        self.publish_to_payment_queue(
            json.dumps({"payment_id": original["payment_id"], "attempt": 1})
        )

        # Когда следующий платёж обработан, consumer уже прочитал повтор.
        next_location = self.create_payment("/after-replay")
        self.wait_for_payment(next_location, "webhook_delivered_at")

        payment = self.api.get(location).raise_for_status().json()
        self.assertEqual(payment["processed_at"], original["processed_at"])
        self.assertEqual(
            payment["webhook_delivered_at"], original["webhook_delivered_at"]
        )
        self.assertEqual(len(self.receiver.calls[path]), 1)

    # Проверяем, что битый JSON попадает в DLQ.
    def test_invalid_message_routes_to_dlq(self) -> None:
        initial_dead_letters = self.dead_letter_count()
        self.publish_to_payment_queue("{broken json")
        self.wait_for_dead_letter(initial_dead_letters)


if __name__ == "__main__":
    unittest.main(verbosity=2)
