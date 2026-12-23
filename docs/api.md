# API

> **Status: planned.** There is no HTTP API yet, so there are no endpoints or schema to browse. This
> page explains how the documentation will work and what every endpoint must include.

## Interactive documentation

FastAPI builds an OpenAPI schema from the code: routes, type hints, Pydantic models and docstrings.
No schema is written by hand. Once the API exists, it will serve:

| Path | Content |
| --- | --- |
| `/docs` | Swagger UI, to read and try the endpoints |
| `/redoc` | ReDoc, a reference page that is easier to read |
| `/openapi.json` | The schema itself, to generate clients |

## Audit

| Swagger requirement | State |
| --- | --- |
| Title, version, description and tag descriptions | Missing, no application yet |
| Endpoint `summary`, docstring and tags | Missing, no endpoints yet |
| Pydantic response models with field descriptions and examples | Missing, no API models yet |
| Error responses with a shared schema | Missing, no API models yet |

The use cases behind most endpoints already exist: `RequestOrderPayment`, `ListDeadLetters`,
`ReplayDeadLetter` and `DiscardDeadLetter`. The one that accepts a booking and sends it to Kafka does
not.

## Checklist for every endpoint

- `tags` and a short `summary`
- A docstring that says what it does and when to use it
- A `response_model` and an explicit success status code
- Every error it can return in `responses`, with the shared error model
- `Field(description=..., examples=[...])` on every request and response field

Errors that the core already defines, and the status each one should use:

| Error | Status |
| --- | --- |
| `OrderNotFoundError`, `SeatNotFoundError`, `DeadLetterNotFoundError` | 404 |
| `InvalidStateTransitionError`, `ReservationExpiredError` | 409 |
| `IdempotencyKeyReusedError`, `DeadLetterAlreadyHandledError` | 409 |
| Invalid request, detected by FastAPI | 422 |
| `MessagePublishError`, `StorageUnavailableError` | 503 |
