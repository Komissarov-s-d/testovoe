import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from time import monotonic

from pydantic import JsonValue

WebhookCall = tuple[float, str, dict[str, JsonValue]]


# Принимает webhook и отвечает в зависимости от тестового сценария.
class WebhookReceiver(BaseHTTPRequestHandler):
    server: "WebhookServer"

    # Записываем попытку и возвращаем нужный для теста HTTP-статус.
    def do_POST(self) -> None:
        payload: dict[str, JsonValue] = json.loads(
            self.rfile.read(int(self.headers["Content-Length"]))
        )
        event_id = self.headers["Idempotency-Key"]
        calls = self.server.calls.setdefault(self.path, [])
        calls.append((monotonic(), event_id, payload))
        print(f"{self.path} attempt={len(calls)} {json.dumps(payload)}", flush=True)

        status = 204
        if self.path == "/fail" or (self.path == "/retry" and len(calls) <= 2):
            status = 503
        self.send_response(status)
        self.end_headers()


# Тестовый HTTP-сервер с журналом вызовов webhook.
class WebhookServer(ThreadingHTTPServer):
    # Открываем порт и готовим журнал вызовов.
    def __init__(self, port: int = 0) -> None:
        super().__init__(("0.0.0.0", port), WebhookReceiver)
        self.calls: dict[str, list[WebhookCall]] = {}


if __name__ == "__main__":
    with WebhookServer(8080) as server:
        server.serve_forever()
