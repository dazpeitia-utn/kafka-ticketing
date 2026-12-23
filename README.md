# Kafka Ticketing

A ticket booking backend, in the style of Ticketmaster, built to sell each seat exactly once while
many users compete for it. It uses Apache Kafka, PostgreSQL and Python, with a hexagonal
architecture.

## Status

| Part | State |
| --- | --- |
| Domain, use cases and PostgreSQL persistence | Done |
| Outbox relay, workers, retries and dead letter queue | Done |
| REST API, live order status (SSE), Redis and metrics | Planned |
| Locust stress test and public deployment | Planned |

There is no HTTP API yet. For now, the system runs as background workers, and the tests exercise it
from end to end.

## What it demonstrates

- **No overselling.** PostgreSQL unique indexes allow one active order per seat, and one per user
  and event, no matter how many workers run.
- **No lost messages.** Each state change and its message are saved in one transaction, and a relay
  publishes them to Kafka.
- **Safe duplicates.** Consumers accept repeated messages without reserving or charging twice.
- **Non-blocking retries.** Failed messages wait in retry topics while the rest continue.
- **Honest failures.** If a charge has an unknown result, the seat stays held until someone resolves
  it.

```mermaid
flowchart LR
    client["Client"] -.-> api["REST API (planned)"]
    api -.-> requested[["ticket.reservation.requested"]]
    requested --> reservation["Reservation worker"]
    reservation --> db[("PostgreSQL")]
    expiration["Expiration worker"] --> db
    db --> relay["Outbox relay"]
    relay --> payments[["ticket.payment.requested"]]
    relay --> events[["Status topics"]]
    payments --> payment["Payment worker"]
    payment --> db
```

## Quickstart

You need [Docker](https://docs.docker.com/get-docker/) with Compose.

```bash
git clone https://github.com/dazpeitia-utn/kafka-ticketing.git
cd kafka-ticketing
docker compose up --build -d
```

This starts Kafka, PostgreSQL and Redis, applies the migrations, creates the topics and runs every
worker. Check that they are up:

```bash
docker compose ps
```

Browse topics, consumer groups and lag in Kafka UI at <http://localhost:8080>.

To stop everything, run `docker compose down`. Add `--volumes` to delete the data too.

## Development

You need [uv](https://docs.astral.sh/uv/), which also installs Python 3.12.

```bash
uv sync
cp .env.example .env
```

With the containers running, you can run any process on your machine. Stop its container first, or
both will share the work:

```bash
docker compose stop payment-worker
uv run ticketing payment-worker
```

### Commands

| Command | What it does |
| --- | --- |
| `alembic upgrade head` | Applies the database migrations |
| `ticketing create-topics` | Creates the missing Kafka topics |
| `ticketing outbox-relay` | Publishes outbox messages to Kafka |
| `ticketing reservation-worker` | Holds or rejects seats |
| `ticketing payment-worker` | Charges orders |
| `ticketing retry-worker` | Returns failed messages to their topic after a delay |
| `ticketing dlq-worker` | Stores messages that ran out of retries |
| `ticketing expiration-worker` | Releases unpaid seats and deletes old history |
| `ticketing dlq list` | Prints failed messages |
| `ticketing dlq replay ID` | Sends a failed message back to its topic |
| `ticketing dlq discard ID` | Marks a failed message as not worth replaying |

Run them with `uv run`, or inside a container:

```bash
docker compose exec dlq-worker ticketing dlq list
```

## Tests

```bash
uv run pytest
```

- **Unit tests** need nothing else.
- **PostgreSQL tests** start their own embedded server. Set `TEST_DATABASE_URL` to use another one.
- **Kafka tests** use the broker at `localhost:9092`, and are skipped if it is not running. Set
  `TEST_KAFKA_BOOTSTRAP_SERVERS` to use another one.

Tests create their own databases and topics and delete them at the end.

### Stress tests

The Locust stress test is planned. Meanwhile, these tests race 100 users for 10 seats, and one user
for 20 seats, against real PostgreSQL:

```bash
uv run pytest tests/integration -k racing
```

### Simulating payment failures

This restarts the payment worker with half of the charges failing:

```bash
PAYMENT_TIMEOUT_RATE=0.25 PAYMENT_UNAVAILABLE_RATE=0.25 docker compose up -d payment-worker
```

### Other checks

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run lint-imports
```

## Configuration

Settings come from environment variables, or from a `.env` file. See [.env.example](.env.example).

| Variable | Default | Description |
| --- | --- | --- |
| `DATABASE_URL` | required | PostgreSQL URL |
| `DATABASE_POOL_SIZE` | `10` | Maximum connections per process |
| `KAFKA_BOOTSTRAP_SERVERS` | required | Kafka brokers |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT` or `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | `PLAIN` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `KAFKA_SASL_USERNAME` | none | Required with `SASL_SSL` |
| `KAFKA_SASL_PASSWORD` | none | Required with `SASL_SSL` |
| `KAFKA_REPLICATION_FACTOR` | `1` | Replicas of each new topic |
| `OUTBOX_BATCH_SIZE` | `500` | Messages the relay publishes at a time |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `0.2` | Wait between checks of an empty outbox |
| `BOOKING_HOLD_SECONDS` | `120` | How long a seat waits for its payment |
| `PAYMENT_LATENCY_MS` | `200` | Latency of the simulated gateway |
| `PAYMENT_DECLINE_RATE` | `0` | Share of declined payments, from 0 to 1 |
| `PAYMENT_UNAVAILABLE_RATE` | `0` | Share of charges that fail with an error, from 0 to 1 |
| `PAYMENT_TIMEOUT_RATE` | `0` | Share of charges that time out, from 0 to 1 |

Docker Compose sets its own database and Kafka addresses. From `.env` it only reads the `BOOKING_`
and `PAYMENT_` variables, and the local ports: `POSTGRES_PORT`, `REDIS_PORT`, `KAFKA_PORT` and
`KAFKA_UI_PORT`.

## Deployment

The project has not been deployed yet. It is prepared for managed services, but this setup is
untested:

1. **PostgreSQL**, such as Neon or Supabase. Paste its URL in `DATABASE_URL`, including
   `?sslmode=require`.
2. **Kafka** with SASL_SSL, such as Confluent Cloud. Set the `KAFKA_` variables and
   `KAFKA_REPLICATION_FACTOR=3`.
3. **Processes.** Build one image from [docker/Dockerfile](docker/Dockerfile). Run
   `alembic upgrade head` and `ticketing create-topics` once, then run each worker as its own
   long-lived service. Give them at least 40 seconds to stop.

Reservation and payment workers scale up to 6 replicas each, one per partition. More than one relay
is safe, but only one works at a time.

## Documentation

- [Architecture](docs/architecture.md): components, Kafka topics, database and delivery guarantees
- [Sequence diagrams](docs/sequences.md): the main flows, step by step
- [API](docs/api.md): state of the API and the standard its endpoints must meet
- [Changelog](CHANGELOG.md)
