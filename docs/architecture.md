# Architecture

The system sells each seat once, even when many users want it at the same time. Kafka absorbs the
traffic spikes and PostgreSQL makes the final decision.

Dashed lines and the word "planned" mark parts that are not built yet.

## Components

```mermaid
flowchart TB
    client["Client"]

    subgraph entry["Entry point"]
        api["REST API and SSE (planned)"]
        redis[("Redis (planned use)")]
    end

    subgraph commands["Command topics"]
        reservationTopic[["ticket.reservation.requested"]]
        paymentTopic[["ticket.payment.requested"]]
    end

    subgraph workers["Workers"]
        reservation["Reservation worker"]
        payment["Payment worker"]
        expiration["Expiration worker"]
    end

    gateway["Simulated payment gateway"]
    db[("PostgreSQL, including the outbox")]
    relay["Outbox relay"]

    subgraph failures["Failure handling"]
        retryTopics[["ticket.retry.5s and ticket.retry.30s"]]
        retry["Retry worker"]
        dlq[["ticket.dlq"]]
        dlqWorker["DLQ worker"]
    end

    subgraph state["State topics"]
        orderEvents[["ticket.order.events"]]
        seatState[["event.seat.state"]]
    end

    projector["Projector (planned)"]

    client -.-> api
    api -.-> redis
    api -.-> reservationTopic
    api -.-> db

    reservationTopic --> reservation
    paymentTopic --> payment
    payment --> gateway
    reservation --> db
    payment --> db
    expiration --> db

    db --> relay
    relay --> paymentTopic
    relay --> orderEvents
    relay --> seatState

    reservation -- "failed" --> retryTopics
    payment -- "failed" --> retryTopics
    retryTopics --> retry
    retry -- "after the delay" --> commands
    reservation -- "permanent error" --> dlq
    payment -- "retries exhausted" --> dlq
    dlq --> dlqWorker
    dlqWorker --> db

    orderEvents -.-> projector
    seatState -.-> projector
    projector -.-> redis
```

Any failed message can take either route: temporary errors go to the retry topics, and permanent
errors or exhausted retries go to the DLQ.

| Process | Consumer group | Responsibility |
| --- | --- | --- |
| `outbox-relay` | none | Publishes the outbox to Kafka |
| `reservation-worker` | `reservation-worker` | Holds the seat or stores why it could not |
| `payment-worker` | `payment-worker` | Charges the order, then sells or releases the seat |
| `retry-worker` | `retry-worker` | Waits, then returns messages to their original topic |
| `dlq-worker` | `dlq-worker` | Stores failed messages and sends uncertain payments to review |
| `expiration-worker` | none | Releases unpaid seats every second and deletes old history every hour |

All of them run from the same image, with a different command.

## Hexagonal layers

Arrows show who imports whom. The core never imports a framework, a driver or an adapter, and
`import-linter` fails if that changes.

```mermaid
flowchart TB
    subgraph infrastructure["infrastructure"]
        wiring["Settings, logging, wiring and command line"]
    end

    subgraph adapters["adapters"]
        inbound["Inbound: Kafka consumers, periodic tasks, API (planned)"]
        outbound["Outbound: PostgreSQL, Kafka, payment gateway, Redis (planned)"]
    end

    subgraph application["application"]
        useCases["Use cases"]
        ports["Ports"]
    end

    subgraph domain["domain"]
        model["Entities, state machines, events and commands"]
    end

    wiring --> inbound
    wiring --> outbound
    inbound --> useCases
    useCases --> ports
    outbound -- "implements" --> ports
    useCases --> model
    ports --> model
```

| Layer | Path | Contains |
| --- | --- | --- |
| Domain | `src/ticketing/domain` | Business rules, in plain Python |
| Application | `src/ticketing/application` | Use cases and the interfaces they need |
| Adapters | `src/ticketing/adapters` | Kafka, PostgreSQL and gateway code |
| Infrastructure | `src/ticketing/infrastructure` | Settings and process startup |

## Order lifecycle

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> PENDING_PAYMENT: seat held
    QUEUED --> REJECTED: seat taken or user has an active order
    PENDING_PAYMENT --> PAYMENT_PROCESSING: user requests payment
    PENDING_PAYMENT --> EXPIRED: hold ran out
    PAYMENT_PROCESSING --> CONFIRMED: approved
    PAYMENT_PROCESSING --> PAYMENT_FAILED: declined
    PAYMENT_PROCESSING --> PAYMENT_REVIEW: retries exhausted
    PAYMENT_REVIEW --> CONFIRMED: replay approved
    PAYMENT_REVIEW --> PAYMENT_FAILED: replay declined
    CONFIRMED --> [*]
    REJECTED --> [*]
    EXPIRED --> [*]
    PAYMENT_FAILED --> [*]
```

- `QUEUED` never reaches the database. The planned API will keep it in Redis.
- An order cannot expire once its payment is requested. The queue may be slow, and the user paid in
  time.
- `PAYMENT_REVIEW` keeps the seat held, because the user may have been charged.

Seats move between `AVAILABLE`, `HELD` and `SOLD`.

## Kafka topics

| Topic | Key | Partitions | Retention | Producer | Consumer |
| --- | --- | --- | --- | --- | --- |
| `ticket.reservation.requested` | `seat_id` | 6 | 1 day | API (planned) | `reservation-worker` |
| `ticket.payment.requested` | `user_id` | 6 | 3 days | `outbox-relay` | `payment-worker` |
| `ticket.order.events` | `order_id` | 6 | 7 days | `outbox-relay` | Projector (planned) |
| `event.seat.state` | `seat_id` | 6 | Compacted | `outbox-relay` | Projector (planned) |
| `ticket.retry.5s` | original key | 3 | 1 day | Workers | `retry-worker` |
| `ticket.retry.30s` | original key | 3 | 1 day | Workers | `retry-worker` |
| `ticket.dlq` | original key | 3 | 14 days | Workers | `dlq-worker` |

Settings live in `src/ticketing/adapters/topics.py`. The replication factor is 1 locally. With 3 or
more, topics also require 2 replicas in sync.

- **Why `seat_id`?** Requests for one seat are processed one by one. With `event_id`, a popular
  event would use a single partition.
- **Why a compacted topic?** Kafka keeps the latest state of each seat, so a new consumer can rebuild
  the seat map from the topic alone.

### Message format

```json
{
  "message_id": "7f0c1f6e-0f43-4a53-9a43-0f6a3c1f2b11",
  "type": "payment.requested",
  "schema_version": 1,
  "occurred_at": "2026-01-01T12:00:00Z",
  "data": {
    "order_id": "0b9f5c52-6c0e-5c57-8b1c-1de3d0f5a001",
    "user_id": "3b0e8f0e-61c9-4f0e-8d0a-6f1f4c7f2c02"
  }
}
```

| Header | Present in | Meaning |
| --- | --- | --- |
| `message_id`, `message_type`, `schema_version` | Every message | Identify the message |
| `retry_count` | Retries and DLQ | Retries already used |
| `not_before` | Retries | When the message can be processed again |
| `original_topic`, `original_partition`, `original_offset` | Retries and DLQ | Where it failed first |
| `error_type`, `error_message`, `failed_at` | Retries and DLQ | The latest failure |

## Database

```mermaid
erDiagram
    events ||--o{ seats : has
    seats ||--o{ orders : "is requested in"
    orders ||--o| payments : "is paid by"

    events {
        uuid id PK
        text name
        timestamptz starts_at
    }
    seats {
        uuid id PK
        uuid event_id FK
        text label
        integer price_cents
        text status
        bigint version
    }
    orders {
        uuid id PK
        uuid user_id
        uuid event_id FK
        uuid seat_id FK
        text idempotency_key
        text status
        timestamptz expires_at
        bigint version
    }
    payments {
        uuid id PK
        uuid order_id FK
        text status
        text gateway_ref
        integer attempts
    }
```

Three more tables support messaging:

- `outbox`: messages waiting to be published
- `processed_events`: the inbox, with the messages each consumer group already handled
- `dead_letters`: a searchable copy of the DLQ

Two partial unique indexes protect the sale. They only cover active orders: `PENDING_PAYMENT`,
`PAYMENT_PROCESSING`, `PAYMENT_REVIEW` and `CONFIRMED`.

| Index | Columns | Prevents |
| --- | --- | --- |
| `uq_active_order_per_seat` | `seat_id` | Selling a seat twice |
| `uq_active_order_per_user_event` | `user_id`, `event_id` | Two purchases by one user for an event |

## Delivery guarantees

Messages are delivered at least once, and duplicates have no effect.

| Risk | Protection |
| --- | --- |
| The process dies between saving and publishing | The outbox is saved with the state change |
| The producer retries a send | Idempotent producer with `acks=all` |
| The relay dies between publishing and marking | It publishes again, and consumers ignore the duplicate |
| A consumer dies halfway | The offset is committed only after the work is saved |
| A reservation arrives twice | The inbox, and an order id derived from the user and idempotency key |
| A payment arrives twice | The locked order status, and one payment id for every attempt |
| Two relays run at once | A PostgreSQL advisory lock lets one work at a time |

If the PostgreSQL connection of a relay drops while it is publishing, another relay can take over
and an old message may arrive late. Messages carry a `version` so consumers can ignore it.

## Failures

| Failure | What happens |
| --- | --- |
| Temporary error, such as a gateway timeout | Retry after 5 seconds, then after 30, then DLQ |
| Unreadable message, broken rule or bug | Straight to the DLQ |
| PostgreSQL is down | The partition waits and tries again every second |
| Kafka rejects a retry or DLQ message | The partition waits and the record is kept |

A database outage does not use the retry topics. Every message would fail, and all of them would end
up in the DLQ.

A dead worker is detected after 10 seconds, and its partitions move to the others.
