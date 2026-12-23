# Kafka Ticketing

A ticket booking backend, in the style of Ticketmaster, built to sell each seat exactly once while
many users compete for it. It uses Apache Kafka, PostgreSQL and Python, with a hexagonal
architecture.

## Status

| Part | State |
| --- | --- |
| Domain, use cases and PostgreSQL persistence | Done |
| Outbox relay, workers, retries and dead letter queue | Done |
| REST API, live order status (SSE), Redis and metrics | Done |
| Locust stress test and public deployment | Planned |

## What it demonstrates

- **No overselling.** PostgreSQL unique indexes allow one active order per seat, and one per user
  and event, no matter how many workers run.
- **No lost messages.** Each state change and its message are saved in one transaction, and a relay
  publishes them to Kafka.
- **Safe duplicates.** Consumers accept repeated messages without reserving or charging twice.
- **Non-blocking retries.** Failed messages wait in retry topics while the rest continue.
- **Honest failures.** If a charge has an unknown result, the seat stays held until someone resolves
  it.
- **Live status.** Buyers follow their order as it changes, without asking again and again.

```mermaid
flowchart LR
    client["Client"] --> api["REST API"]
    api --> requested[["ticket.reservation.requested"]]
    requested --> reservation["Reservation worker"]
    reservation --> db[("PostgreSQL")]
    expiration["Expiration worker"] --> db
    db --> relay["Outbox relay"]
    relay --> payments[["ticket.payment.requested"]]
    relay --> events[["Status topics"]]
    payments --> payment["Payment worker"]
    payment --> db
    events --> projector["Projector"]
    projector --> redis[("Redis")]
    redis -- "live status" --> api
```

## Quickstart

You need [Docker](https://docs.docker.com/get-docker/) with Compose.

```bash
git clone https://github.com/dazpeitia-utn/kafka-ticketing.git
cd kafka-ticketing
docker compose up --build -d
```

This starts Kafka, PostgreSQL and Redis, applies the migrations, creates the topics and runs the API
and every worker. Then put an event with 50 seats on sale:

```bash
docker compose exec api ticketing create-event "Summer Festival"
```

| Address | What you find there |
| --- | --- |
| <http://localhost:8000/docs> | Swagger UI, to read and try the API |
| <http://localhost:8080> | Kafka UI, with topics, messages and consumer groups |
| <http://localhost:9090> | Prometheus, with the metrics of every process |

To buy a seat in Swagger:

1. `GET /v1/events` and `GET /v1/events/{event_id}/seats` give you an event and a free seat.
2. `POST /v1/bookings` books it. Use any UUID as `X-User-Id` and any text as `Idempotency-Key`.
3. `POST /v1/orders/{order_id}/payment` pays for it. You have 2 minutes.
4. `GET /v1/orders/{order_id}` shows the order as `CONFIRMED`.

The admin endpoints need the key `local-admin-key`.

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
| `ticketing create-event NAME` | Puts an event on sale. `--help` lists its options |
| `ticketing api` | Runs the HTTP API |
| `ticketing outbox-relay` | Publishes outbox messages to Kafka |
| `ticketing reservation-worker` | Holds or rejects seats |
| `ticketing payment-worker` | Charges orders |
| `ticketing retry-worker` | Returns failed messages to their topic after a delay |
| `ticketing dlq-worker` | Stores messages that ran out of retries |
| `ticketing expiration-worker` | Releases unpaid seats and deletes old history |
| `ticketing projector` | Copies orders and seats to Redis for the API |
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
- **Redis and API tests** use the server at `localhost:6379`, and are skipped if it is not running.
  Set `TEST_REDIS_URL` to use another one.

Tests create their own databases, topics and Redis keys, and delete them at the end.

### Stress tests

The Locust stress test is planned. Meanwhile, these tests race 100 users for 10 seats, and one user
for 20 seats, against real PostgreSQL:

```bash
uv run pytest tests/integration -k racing
```

### Simulating payment failures

To choose the result of one payment, send `{"scenario": "DECLINED"}` in the body of
`POST /v1/orders/{order_id}/payment`. The [API guide](docs/api.md#simulating-payments) lists the
options. Docker Compose turns on the `API_DEMO_MODE` setting that allows it.

To make payments fail at random, this restarts the payment worker with half of the charges failing:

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
| `REDIS_URL` | required | Redis URL |
| `API_ADMIN_KEY` | required | Key for the admin endpoints, 8 characters or more |
| `API_HOST` | `127.0.0.1` | Address where the API listens |
| `API_PORT` | `8000` | Port of the API. `PORT` works too |
| `API_DEMO_MODE` | `false` | Lets buyers choose the result of a payment. Never use it with a real gateway |
| `API_CORS_ORIGINS` | empty | Web pages allowed to call the API, separated by commas |
| `API_RATE_LIMIT` | `20` | Bookings allowed per user in each window |
| `API_RATE_WINDOW_SECONDS` | `10` | Length of that window |
| `METRICS_PORT` | `0` | Port where a worker serves its metrics. `0` turns them off |
| `BOOKING_HOLD_SECONDS` | `120` | How long a seat waits for its payment |
| `PAYMENT_LATENCY_MS` | `200` | Latency of the simulated gateway |
| `PAYMENT_DECLINE_RATE` | `0` | Share of declined payments, from 0 to 1 |
| `PAYMENT_UNAVAILABLE_RATE` | `0` | Share of charges that fail with an error, from 0 to 1 |
| `PAYMENT_TIMEOUT_RATE` | `0` | Share of charges that time out, from 0 to 1 |

Docker Compose sets its own database, Redis and Kafka addresses. From `.env` it only reads the
`API_`, `BOOKING_` and `PAYMENT_` variables, except `API_HOST`, and the local ports:
`POSTGRES_PORT`, `REDIS_PORT`, `KAFKA_PORT`, `KAFKA_UI_PORT` and `PROMETHEUS_PORT`.

## Deployment

The project has not been deployed yet. It is prepared for managed services, but this setup is
untested:

1. **PostgreSQL**, such as Neon or Supabase. Paste its URL in `DATABASE_URL`, including
   `?sslmode=require`.
2. **Kafka** with SASL_SSL, such as Confluent Cloud. Set the `KAFKA_` variables and
   `KAFKA_REPLICATION_FACTOR=3`.
3. **Redis**, such as Upstash. Paste its URL in `REDIS_URL`.
4. **API.** Set your own `API_ADMIN_KEY`, `API_HOST=0.0.0.0` and the address of your website in
   `API_CORS_ORIGINS`. `X-User-Id` is not authentication, so put a real login in front of the API
   before selling anything.
5. **Processes.** Build one image from [docker/Dockerfile](docker/Dockerfile). Run
   `alembic upgrade head` and `ticketing create-topics` once, then run the API and each worker
   as its own long-lived service. Give them at least 40 seconds to stop.

Reservation and payment workers scale up to 6 replicas each, one per partition. More than one relay
is safe, but only one works at a time.

## Documentation

- [Architecture](docs/architecture.md): components, Kafka topics, database and delivery guarantees
- [Sequence diagrams](docs/sequences.md): the main flows, step by step
- [API](docs/api.md): endpoints, live status, errors and the standard for new endpoints
- [Changelog](CHANGELOG.md)
