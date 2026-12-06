from typing import Literal

from pydantic import EmailStr, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = (
        "postgresql+psycopg://taskflow:taskflow@localhost:5432/taskflow"
    )
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"


class BrokerSettings(Settings):
    rabbitmq_url: SecretStr = SecretStr("amqp://taskflow:taskflow@localhost:5672/")
    jobs_queue: str = Field(default="taskflow.jobs", min_length=1, max_length=255)


class SMTPSettings(Settings):
    smtp_host: str = Field(default="localhost", min_length=1)
    smtp_port: int = Field(default=1025, ge=1, le=65535)
    smtp_from: EmailStr = "taskflow@example.com"
    smtp_timeout: float = Field(default=10, gt=0, allow_inf_nan=False)
