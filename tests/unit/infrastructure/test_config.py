import pytest
from pydantic import SecretStr, ValidationError

from ticketing.infrastructure.config import ApiSettings, DatabaseSettings, KafkaSettings


@pytest.mark.parametrize("scheme", ["postgres", "postgresql", "postgresql+psycopg"])
def test_database_url_always_uses_psycopg(scheme: str) -> None:
    settings = DatabaseSettings(url=SecretStr(f"{scheme}://u:p@host/db?sslmode=require"))

    assert settings.url.get_secret_value() == "postgresql+psycopg://u:p@host/db?sslmode=require"
    assert "u:p" not in repr(settings)


def test_other_databases_are_rejected() -> None:
    with pytest.raises(ValidationError):
        DatabaseSettings(url=SecretStr("mysql://u:p@host/db"))


def test_local_kafka_needs_no_credentials() -> None:
    settings = KafkaSettings(bootstrap_servers="localhost:9092")

    assert settings.client_config() == {
        "bootstrap.servers": "localhost:9092",
        "security.protocol": "PLAINTEXT",
    }


def test_managed_kafka_uses_sasl() -> None:
    settings = KafkaSettings(
        bootstrap_servers="cloud:9092",
        security_protocol="SASL_SSL",
        sasl_username="user",
        sasl_password=SecretStr("secret"),
    )

    assert settings.client_config() == {
        "bootstrap.servers": "cloud:9092",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "user",
        "sasl.password": "secret",
    }
    assert "secret" not in repr(settings)


def test_sasl_without_credentials_is_rejected() -> None:
    with pytest.raises(ValidationError):
        KafkaSettings(bootstrap_servers="cloud:9092", security_protocol="SASL_SSL")


def test_a_weak_token_secret_is_rejected() -> None:
    assert ApiSettings(token_secret=SecretStr("")).token_secret is None
    assert ApiSettings(token_secret=SecretStr("x" * 32)).token_secret is not None
    with pytest.raises(ValidationError):
        ApiSettings(token_secret=SecretStr("too short"))
