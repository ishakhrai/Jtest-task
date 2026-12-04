from typing import Literal

from faststream.rabbit.schemas.queue import QuorumQueueArgs
from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import URL


class DatabaseSettings(BaseModel):
    """PostgreSQL: the visits and billing schemas."""

    host: str = "localhost"
    port: int = Field(default=5432, ge=1)
    name: str = "app"
    user: str = "app"
    password: SecretStr
    pool_size: int = Field(default=10, ge=1)
    command_timeout: float = Field(default=10.0, gt=0)  # seconds per statement; a dead connection must not hang forever

    @property
    def url(self) -> URL:
        # URL.create escapes the password; printing it masks the password.
        return URL.create(
            "postgresql+asyncpg", self.user, self.password.get_secret_value(), self.host, self.port, self.name
        )


class RabbitMQSettings(BaseModel):
    """RabbitMQ: carries visit events from the outbox relay to Billing. Only the worker connects.

    The names are the contract between the modules: one value for the publisher and every consumer,
    and the same value for the api and the worker. Changing one on a live system is a migration, not a
    redeploy: the old queue stays behind with whatever is in it.
    """

    url: SecretStr
    visits_exchange: str = "visits.events"  # topic exchange Visits publishes to
    # Routing key, stored with every outbox row as its event type: rows written under an old value
    # are still published with it, so keep the old binding until the outbox has drained.
    visit_completed_key: str = "visit.completed"
    billing_queue: str = "billing.visit-completed"
    billing_dead_letter_queue: str = "billing.visit-completed.dlq"
    # Arguments of the billing queue as RabbitMQ takes them (JSON in the environment), merged over the
    # defaults in app/billing/consumer.py: dead-lettering to the queue above and no delivery limit.
    # Those defaults are what "a completed visit always gets a billing record" rests on: a finite
    # x-delivery-limit, a TTL or a length limit that drops messages gives it up. RabbitMQ refuses to
    # change the arguments of an existing queue: the worker will not start until they agree.
    billing_queue_arguments: QuorumQueueArgs = {}


class OutboxSettings(BaseModel):
    """Outbox relay: publishes the events Visits has committed."""

    poll_interval: float = Field(default=1.0, gt=0)  # seconds between polls when idle or after a failure
    batch_size: int = Field(default=100, ge=1)
    publish_timeout: float = Field(default=5.0, gt=0)  # seconds; the batch's rows stay locked meanwhile


class BillingSettings(BaseModel):
    """Billing consumer: retries a failing event in place, then requeues it and starts over."""

    # One round is max_attempts x (attempt_timeout + retry_delay): 1 minute when attempts fail at once,
    # about 2 when each one hangs. It must stay well under RabbitMQ's consumer ack timeout (30 minutes).
    max_attempts: int = Field(default=12, ge=1)
    attempt_timeout: float = Field(default=5.0, gt=0)  # seconds for one attempt: connect, insert, commit
    retry_delay: float = Field(default=5.0, ge=0)  # seconds


class ApiSettings(BaseModel):
    """HTTP API."""

    max_page_size: int = Field(default=100, ge=1)


class Settings(BaseSettings):
    """Read from the environment, one prefix per group: DB__HOST, OUTBOX__POLL_INTERVAL, ..."""

    model_config = SettingsConfigDict(env_file=".env", env_nested_delimiter="__", extra="ignore")

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_format: Literal["text", "json"] = "text"  # json in production, for the log collector
    db: DatabaseSettings
    rabbitmq: RabbitMQSettings
    outbox: OutboxSettings = OutboxSettings()
    billing: BillingSettings = BillingSettings()
    api: ApiSettings = ApiSettings()


settings = Settings()
