# Kafka Ticketing

[![CI](https://github.com/dazpeitia-utn/kafka-ticketing/actions/workflows/ci.yml/badge.svg)](https://github.com/dazpeitia-utn/kafka-ticketing/actions/workflows/ci.yml)

A ticket booking backend, in the style of Ticketmaster, built to sell each seat exactly once while
many users compete for it. It uses Apache Kafka, PostgreSQL and Python, with a hexagonal
architecture.

## Status

| Part | State |
| --- | --- |
| Domain, use cases and PostgreSQL persistence | Done |
| Outbox relay, workers, retries and dead letter queue | Done |
| REST API, live order status (SSE), Redis and metrics | Done |
| Accounts, sessions and roles | Done |
| Stress test, continuous integration and deployment guide | Done |
| Production setup for one server, with HTTPS and backups | Done |
| Public deployment | Planned |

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

1. `POST /v1/auth/guest` gives you an `access_token`. Click **Authorize** and paste it.
2. `GET /v1/events` and `GET /v1/events/{event_id}/seats` give you an event and a free seat.
3. `POST /v1/bookings` books it. Use any text as `Idempotency-Key`.
4. `POST /v1/orders/{order_id}/payment` pays for it. You have 2 minutes.
5. `GET /v1/orders/{order_id}` shows the order as `CONFIRMED`.

For the admin endpoints, get the token from `POST /v1/auth/login` instead, with the account that Docker
Compose creates: `operator@example.com` and `local-operator`.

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
| `ticketing save-user EMAIL --role ROLE` | Creates an account, or replaces its role and password |
| `ticketing api` | Runs the HTTP API |
| `ticketing all-workers` | Runs every worker below in one process |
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

With the containers running, 200 buyers compete for 10 seats:

```bash
uv run locust -f stress/locustfile.py --headless --only-summary -u 200 -r 200 -t 60s --database-url postgresql://ticketing:ticketing@127.0.0.1:5432/ticketing
```

Buyers repeat some bookings and every payment. At the end, the test reads the orders and the charges,
and fails if a seat was sold twice, an order was paid twice or any request failed.

`--seats` changes the number of seats, and `--decline-rate 0.4` declines 40% of the payments, so their
seats go back on sale. Without `--headless`, Locust opens its web page at <http://localhost:8089>.

Results on a laptop with 12 cores, with everything on the same machine:

| Buyers | Seats | Conditions | Requests | Failed | Seats sold twice |
| --- | --- | --- | --- | --- | --- |
| 200 | 10 | None | 2,103 | 0 | 0 |
| 500 | 50 | 40% of payments declined | 18,110 | 0 | 0 |
| 500 | 50 | The same, and two workers killed halfway | 37,330 | 0 | 0 |

### Simulating payment failures

To choose the result of one payment, send `{"scenario": "DECLINED"}` in the body of
`POST /v1/orders/{order_id}/payment`. The [API guide](docs/api.md#simulating-payments) lists the
options. Docker Compose turns on the `API_DEMO_MODE` setting that allows it.

To make payments fail at random, this restarts the payment worker with half of the charges failing:

```bash
PAYMENT_TIMEOUT_RATE=0.25 PAYMENT_UNAVAILABLE_RATE=0.25 docker compose up -d payment-worker
```

### Other checks

GitHub Actions runs these, all the tests and the stress test on every pull request.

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
| `API_TOKEN_SECRET` | none | Signs the sessions, 32 characters or more. Without it, they end when the API restarts |
| `API_TOKEN_MINUTES` | `60` | How long a session lasts |
| `API_AUTH_RATE_LIMIT` | `30` | Requests to sign up, log in or enter as a guest that one address can send per minute |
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
`POSTGRES_PORT`, `REDIS_PORT`, `KAFKA_PORT`, `KAFKA_UI_PORT` and `PROMETHEUS_PORT`. It also reads
`OPERATOR_PASSWORD`, for the account `operator@example.com`.

## Deployment

The [deployment guide](docs/deployment.md) explains two ways to publish it, step by step:

- **On one server,** with `docker-compose.prod.yml`. It includes HTTPS and daily backups.
- **On managed services.** The API and the workers run from one image, as two processes.

The project has not been deployed to the cloud yet.

## Documentation

- [Architecture](docs/architecture.md): components, Kafka topics, database and delivery guarantees
- [Sequence diagrams](docs/sequences.md): the main flows, step by step
- [API](docs/api.md): endpoints, sessions and roles, live status, errors and the standard for new endpoints
- [Deployment](docs/deployment.md): how to run it on one server or on managed services
- [Changelog](CHANGELOG.md)
