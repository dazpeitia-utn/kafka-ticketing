"""Settings read from environment variables or a local ``.env`` file."""

from datetime import timedelta
from typing import Annotated, Literal, Self

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_DRIVER = "postgresql+psycopg://"


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="DATABASE_", env_file=".env", extra="ignore")

    url: SecretStr
    pool_size: int = Field(default=10, ge=1)

    @field_validator("url")
    @classmethod
    def _select_driver(cls, value: SecretStr) -> SecretStr:
        """Accept the plain URLs that Neon, Supabase and similar services provide."""
        url = value.get_secret_value()
        for prefix in ("postgres://", "postgresql://"):
            if url.startswith(prefix):
                return SecretStr(_DRIVER + url.removeprefix(prefix))
        if not url.startswith(_DRIVER):
            raise ValueError("DATABASE_URL must be a PostgreSQL URL")
        return value


class KafkaSettings(BaseSettings):
    """The same settings work for local Kafka and for managed clusters with SASL."""

    model_config = SettingsConfigDict(env_prefix="KAFKA_", env_file=".env", extra="ignore")

    bootstrap_servers: str
    security_protocol: Literal["PLAINTEXT", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] = "PLAIN"
    sasl_username: str | None = None
    sasl_password: SecretStr | None = None
    replication_factor: int = Field(default=1, ge=1)

    @model_validator(mode="after")
    def _require_credentials(self) -> Self:
        if self.security_protocol == "SASL_SSL" and not (self.sasl_username and self.sasl_password):
            raise ValueError("SASL_SSL needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
        return self

    def client_config(self) -> dict[str, str]:
        """Connection options shared by producers, consumers and admin clients."""
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
        }
        if self.security_protocol == "SASL_SSL" and self.sasl_username and self.sasl_password:
            config |= {
                "sasl.mechanism": self.sasl_mechanism,
                "sasl.username": self.sasl_username,
                "sasl.password": self.sasl_password.get_secret_value(),
            }
        return config


class OutboxSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="OUTBOX_", env_file=".env", extra="ignore")

    batch_size: int = Field(default=500, ge=1)
    poll_interval_seconds: float = Field(default=0.2, gt=0)


class BookingSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="BOOKING_", env_file=".env", extra="ignore")

    hold_seconds: int = Field(default=120, ge=1)

    @property
    def hold_for(self) -> timedelta:
        return timedelta(seconds=self.hold_seconds)


Rate = Annotated[float, Field(ge=0, le=1)]


class PaymentSettings(BaseSettings):
    """Behavior of the simulated gateway. Rates go from 0 (never) to 1 (always)."""

    model_config = SettingsConfigDict(env_prefix="PAYMENT_", env_file=".env", extra="ignore")

    latency_ms: int = Field(default=200, ge=0)
    decline_rate: Rate = 0
    unavailable_rate: Rate = 0
    timeout_rate: Rate = 0


class RedisSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="REDIS_", env_file=".env", extra="ignore")

    url: SecretStr


class MetricsSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="METRICS_", env_file=".env", extra="ignore")

    # Workers serve their metrics here. 0 turns them off. The API always serves /metrics.
    port: int = Field(default=0, ge=0, le=65_535)


class ApiSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="API_", env_file=".env", extra="ignore", populate_by_name=True
    )

    # Signs the sessions. Without it, each start of the API creates one and ends the old sessions.
    token_secret: SecretStr | None = None
    token_minutes: int = Field(default=60, ge=1)
    # Requests to sign up, log in or enter as a guest that one address can send per minute.
    auth_rate_limit: int = Field(default=30, ge=1)
    host: str = "127.0.0.1"
    # Hosting platforms such as Railway and Render choose the port through PORT.
    port: int = Field(default=8000, validation_alias=AliasChoices("API_PORT", "PORT"))
    # Lets buyers choose the result of a payment. Never turn it on with a real gateway.
    demo_mode: bool = False
    # Web pages allowed to call the API, separated by commas.
    cors_origins: str = ""
    rate_limit: int = Field(default=20, ge=1)
    rate_window_seconds: int = Field(default=10, ge=1)

    @field_validator("token_secret")
    @classmethod
    def _check_secret(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None or not value.get_secret_value():  # Docker Compose sends it empty.
            return None
        if len(value.get_secret_value()) < 32:
            raise ValueError("API_TOKEN_SECRET needs 32 characters or more")
        return value
