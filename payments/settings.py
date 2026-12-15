from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings


# Адрес PostgreSQL из переменных окружения.
class DatabaseSettings(BaseSettings):
    database_url: str


# Ключ для входящих запросов к API.
class ApiSettings(BaseSettings):
    api_key: SecretStr = Field(min_length=1)


# Адрес RabbitMQ для воркера.
class WorkerSettings(BaseSettings):
    rabbitmq_url: str
