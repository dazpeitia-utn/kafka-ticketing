# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Accounts with email and password, and sessions that last one hour.
- Roles: `BUYER`, `ORGANIZER` and `OPERATOR`. Only the last two can create events, and only operators
  handle failed messages and payments in review.
- Guest sessions in demo mode, to buy without an account.
- `ticketing save-user` command, which creates accounts with any role. Docker Compose uses it to create
  `operator@example.com`.
- `docker-compose.prod.yml`, which runs the whole system on one server, with HTTPS, daily backups and only
  the API open to the internet.
- `API_TOKEN_SECRET`, `API_TOKEN_MINUTES` and `API_AUTH_RATE_LIMIT` settings.

### Changed

- Bookings and orders need an `Authorization: Bearer` header, and answer `401` without it.
- The log records which user created an event, or resolved a payment or failed message.

### Removed

- `X-User-Id` header. The user comes from the token.
- `X-Admin-Key` header and `API_ADMIN_KEY` setting. Admin endpoints need a role.

### Security

- Nobody can act as another user by sending their id.
- Attempts to log in are limited, and passwords are stored with Argon2id.

## [0.1.0] - 2026-12-24

### Added

- Domain model for seats, orders and payments, with explicit state machines.
- Hexagonal structure, with import rules that keep frameworks out of the core.
- PostgreSQL schema and migrations. Partial unique indexes allow one active order per seat, and one
  per user and event.
- Transactional outbox and a relay that publishes it to Kafka at least once, in order per key.
- Inbox table, so a repeated reservation message has no effect.
- Seven Kafka topics, created by `ticketing create-topics`, including the compacted topic
  `event.seat.state`.
- Idempotent Kafka producer, for local clusters and managed clusters with SASL_SSL.
- REST API to list events and seats, book, follow and pay an order, with Swagger UI and ReDoc.
- Endpoints to get one event and to list the orders of a user with their event and seat.
- Demo mode, where a buyer can choose the result of a payment: approved, declined, timeout or
  unavailable.
- Live order status through server-sent events.
- Admin endpoints to create events and to list, replay and discard failed messages.
- Projector worker, which copies orders and seats to Redis and rebuilds the seat map on every start.
- Queue position, a limit of bookings per user and a short lock per seat, all in Redis.
- `/health` and `/ready` endpoints.
- Prometheus metrics in the API and every worker, including consumer lag, and a Prometheus server in
  Docker Compose.
- `ticketing create-event` command.
- Reservation, payment and expiration workers.
- Retry topics with delays of 5 and 30 seconds, and a dead letter queue.
- Admin endpoints to list the payments in review, and to confirm or cancel their orders by hand.
- `ticketing dlq` command to list, replay and discard failed messages.
- `PAYMENT_REVIEW` status, which keeps the seat held while the result of a charge is unknown.
- Simulated payment gateway with configurable latency and failure rates.
- Hourly cleanup of published outbox messages after 7 days and inbox entries after 30 days.
- Docker Compose environment with Kafka in KRaft mode, PostgreSQL, Redis and Kafka UI.
- Stress test with Locust, which fails if a seat is sold twice or an order is paid twice.
- GitHub Actions workflow with the checks, all the tests and the stress test.
- `ticketing all-workers` command, which runs every worker in one process.
- Deployment guide for managed services.
- Project documentation: README, architecture, sequence diagrams, API guide and this changelog.

### Changed

- Replaying a payment moves its order from `PAYMENT_REVIEW` back to `PAYMENT_PROCESSING`, so nobody can
  release its seat in the middle of a charge.
- Logs from libraries are JSON too, like the rest.

### Fixed

- Running out of PostgreSQL connections pauses the work, instead of sending messages to the dead
  letter queue.
- Under heavy load, Redis commands get a connection in order of arrival, so none waits until it fails.
- The API keeps idle connections open for 75 seconds. Clients could reuse one while it was closing.
- `ticketing create-topics` tries again when the first connection to the cluster is replaced.

[Unreleased]: https://github.com/dazpeitia-utn/kafka-ticketing/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/dazpeitia-utn/kafka-ticketing/releases/tag/v0.1.0
