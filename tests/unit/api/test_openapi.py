"""Keeps Swagger complete. See the checklist in docs/api.md."""

from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager
from typing import Any

import pytest

from ticketing.adapters.inbound.api.app import create_app
from ticketing.adapters.inbound.api.services import ApiServices


def no_services() -> AbstractAsyncContextManager[ApiServices]:
    raise AssertionError("the schema does not need services")


SCHEMA: dict[str, Any] = create_app(no_services).openapi()
OPERATIONS = [
    pytest.param(operation, id=f"{method.upper()} {path}")
    for path, methods in SCHEMA["paths"].items()
    for method, operation in methods.items()
]
SYSTEM_TAG = "System"
PUBLIC = {
    "GET /v1/events",
    "GET /v1/events/{event_id}",
    "GET /v1/events/{event_id}/seats",
    "POST /v1/auth/signup",
    "POST /v1/auth/login",
    "POST /v1/auth/guest",
    "GET /health",
    "GET /ready",
    "GET /metrics",
}


def test_every_other_endpoint_needs_a_token() -> None:
    open_to_all = {param.id for param in OPERATIONS if "security" not in param.values[0]}  # type: ignore[operator]
    assert open_to_all == PUBLIC


def test_the_api_is_described() -> None:
    assert SCHEMA["info"]["description"]
    used = {tag for param in OPERATIONS for tag in param.values[0]["tags"]}  # type: ignore[index]
    assert used == {tag["name"] for tag in SCHEMA["tags"] if tag["description"]}


@pytest.mark.parametrize("operation", OPERATIONS)
def test_every_endpoint_is_documented(operation: dict[str, Any]) -> None:
    assert operation["summary"]
    assert operation["description"]
    for parameter in operation.get("parameters", []):
        assert parameter["description"], parameter["name"]
    for status, response in operation["responses"].items():
        assert response["description"], status
        if status != "204":
            assert response["content"], status


@pytest.mark.parametrize("operation", OPERATIONS)
def test_every_endpoint_documents_its_errors(operation: dict[str, Any]) -> None:
    if SYSTEM_TAG in operation["tags"]:
        return
    responses = operation["responses"]
    assert "503" in responses
    if "parameters" in operation or "requestBody" in operation:
        assert "422" in responses
    if "security" in operation:
        assert "401" in responses
    if "Admin" in operation["tags"]:
        assert "403" in responses
    for status, response in responses.items():
        if status.startswith(("4", "5")):
            schema = response["content"]["application/json"]["schema"]
            assert schema == {"$ref": "#/components/schemas/ErrorResponse"}, status


def fields() -> Iterator[Any]:
    for name, schema in SCHEMA["components"]["schemas"].items():
        for field, definition in schema.get("properties", {}).items():
            yield pytest.param(definition, id=f"{name}.{field}")


@pytest.mark.parametrize("field", list(fields()))
def test_every_field_has_a_description_and_an_example(field: dict[str, Any]) -> None:
    assert field["description"]
    assert field["examples"]
