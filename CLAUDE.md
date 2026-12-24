# Working on this repository

Event-driven ticket booking system: Python 3.12, Kafka, PostgreSQL, hexagonal architecture.
Start with [README.md](README.md) and [docs/architecture.md](docs/architecture.md).

## Documentation rules

Documentation lives in this repository and changes in the same pull request as the code.

1. **Changelog.** Every meaningful change to code, configuration, the database schema or a Kafka
   topic adds an entry under `[Unreleased]` in `CHANGELOG.md`. Use one of these groups: `Added`,
   `Changed`, `Deprecated`, `Removed`, `Fixed`, `Security`. Describe the effect, not the diff.
2. **Docs in sync.** When an endpoint, Kafka topic, worker, environment variable or major flow is
   added or changed, update whichever of these describe it: `README.md`, `docs/architecture.md`,
   `docs/sequences.md`, `docs/api.md`, `docs/deployment.md`.
3. **Endpoints.** Every FastAPI endpoint has a docstring, `tags`, `summary`, a response model and
   its HTTP error responses. Every Pydantic field in the API has a description and an example.
   The full checklist is in `docs/api.md`.
4. **Only document what exists.** Mark anything not built yet as planned, and remove the mark
   when it ships.
5. **Mermaid.** Diagrams must render on GitHub. Do not use HTML tags or semicolons in labels, and
   quote flowchart labels that contain punctuation.

Versions follow SemVer. A release renames `[Unreleased]` to the version and date, updates
`version` in `pyproject.toml` and gets a git tag. Only release when asked.

## Checks

Run all of them before you call a change finished:

```bash
uv run ruff format --check .
uv run ruff check .
uv run mypy
uv run lint-imports
uv run pytest
```

The Kafka tests are skipped if no broker is running. Start one with `docker compose up -d kafka`
and set `TEST_KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, which turns a missing broker into a failure.

After a change to the booking or payment flow, run the stress test too. The README explains how.

## Design rules

- `domain` and `application` never import a framework or a driver. `import-linter` enforces it.
- PostgreSQL prevents overselling, through partial unique indexes. Kafka ordering and Redis only
  reduce contention.
- State changes and their messages are saved in one transaction, through the outbox. Publish
  straight to Kafka only when there is no database change behind the message.
- Every consumer tolerates duplicates. Offsets are committed after the work is saved.
- Lock the order before its seat.
- Never release a seat while the result of its charge is unknown.
- Message payloads are a public contract. Changing a field needs a new `schema_version`. Adding an
  optional field does not.
- Never edit a migration that is already on `main`. Add a new one.
