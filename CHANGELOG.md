# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
- Reservation, payment and expiration workers.
- Retry topics with delays of 5 and 30 seconds, and a dead letter queue.
- `ticketing dlq` command to list, replay and discard failed messages.
- `PAYMENT_REVIEW` status, which keeps the seat held while the result of a charge is unknown.
- Simulated payment gateway with configurable latency and failure rates.
- Hourly cleanup of published outbox messages after 7 days and inbox entries after 30 days.
- Docker Compose environment with Kafka in KRaft mode, PostgreSQL, Redis and Kafka UI.
- Project documentation: README, architecture, sequence diagrams, API guide and this changelog.

[Unreleased]: https://github.com/dazpeitia-utn/kafka-ticketing/commits/main
