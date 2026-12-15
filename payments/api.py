from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from secrets import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Request,
    Response,
    Security,
    status,
)
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader

from payments import service
from payments.database import engine
from payments.schemas import PaymentAccepted, PaymentCreate, PaymentDetails
from payments.settings import ApiSettings

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


# Загружаем ключ API при старте и закрываем соединения при остановке.
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.api_key = ApiSettings().api_key.get_secret_value().encode()
    try:
        yield
    finally:
        await engine.dispose()


# Проверяем ключ из заголовка X-API-Key.
async def require_api_key(
    api_key: Annotated[str | None, Security(api_key_header)],
) -> None:
    expected_key: bytes = app.state.api_key
    if api_key is None or not compare_digest(api_key.encode(), expected_key):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "Invalid or missing API key",
            headers={"WWW-Authenticate": "APIKey"},
        )


app = FastAPI(
    title="Payment Processing Service",
    version="1.0.0",
    lifespan=lifespan,
    dependencies=[Depends(require_api_key)],
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)


# Сохраняем 422, даже если исходное значение нельзя вернуть как JSON.
@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    request: Request, error: RequestValidationError
) -> JSONResponse:
    try:
        return await request_validation_exception_handler(request, error)
    except ValueError:
        details = [
            {"loc": item["loc"], "msg": item["msg"], "type": item["type"]}
            for item in error.errors()
        ]
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"detail": details},
        )


# Отдаём OpenAPI-схему с той же авторизацией, что и у платежей.
@app.get("/openapi.json", include_in_schema=False)
async def openapi_schema() -> JSONResponse:
    return JSONResponse(app.openapi())


# Принимаем запрос и возвращаем ссылку на платёж.
@app.post(
    "/api/v1/payments",
    response_model=PaymentAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        409: {"description": "Idempotency key already used with a different payload"}
    },
)
async def create_payment(
    payload: PaymentCreate,
    response: Response,
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key", min_length=1, max_length=255, pattern=r"^[!-~]+$"
        ),
    ],
) -> PaymentAccepted:
    try:
        payment = await service.create_payment(payload, idempotency_key)
    except service.IdempotencyConflict as error:
        raise HTTPException(status.HTTP_409_CONFLICT, str(error)) from error

    response.headers["Location"] = f"/api/v1/payments/{payment.id}"
    return PaymentAccepted.model_validate(payment)


# Возвращаем детали платежа и результат доставки webhook.
@app.get(
    "/api/v1/payments/{payment_id}",
    response_model=PaymentDetails,
    responses={404: {"description": "Payment not found"}},
)
async def get_payment(payment_id: UUID) -> PaymentDetails:
    payment = await service.find_payment(payment_id)
    if payment is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Payment not found")
    return PaymentDetails.model_validate(payment)
