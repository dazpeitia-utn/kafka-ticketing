# Architecture

The system sells each seat once, even when many users want it at the same time. Kafka absorbs the
traffic spikes and PostgreSQL makes the final decision.

## Components

```mermaid
flowchart TB
    client["Client"]

    subgraph entry["Entry point"]
        api["REST API and SSE"]
        redis[("Redis")]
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

    projector["Projector"]

    client --> api
    api --> redis
    api --> reservationTopic
    api --> db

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

    orderEvents --> projector
    seatState --> projector
    projector --> redis
```

Any failed message can take either route: temporary errors go to the retry topics, and permanent
errors or exhausted retries go to the DLQ.

| Process | Consumer group | Responsibility |
| --- | --- | --- |
| `api` | none | Accepts bookings and payments, and shows their status |
| `outbox-relay` | none | Publishes the outbox to Kafka |
| `reservation-worker` | `reservation-worker` | Holds the seat or stores why it could not |
| `payment-worker` | `payment-worker` | Charges the order, then sells or releases the seat |
| `retry-worker` | `retry-worker` | Waits, then returns messages to their original topic |
| `dlq-worker` | `dlq-worker` | Stores failed messages and sends uncertain payments to review |
| `expiration-worker` | none | Releases unpaid seats every second and deletes old history every hour |
| `projector` | `projector` | Copies orders and seats to Redis for the API |

All of them run from the same image, with a different command. `ticketing all-workers` runs every
worker in one process, for small deployments.

## Hexagonal layers

Arrows show who imports whom. The core never imports a framework, a driver or an adapter, and
`import-linter` fails if that changes.

```mermaid
flowchart TB
    subgraph infrastructure["infrastructure"]
        wiring["Settings, logging, wiring and command line"]
    end

    subgraph adapters["adapters"]
        inbound["Inbound: Kafka consumers, periodic tasks, API"]
        outbound["Outbound: PostgreSQL, Kafka, payment gateway, Redis, passwords and tokens"]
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
| Adapters | `src/ticketing/adapters` | HTTP, Kafka, PostgreSQL, Redis and gateway code |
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
    PAYMENT_REVIEW --> PAYMENT_PROCESSING: operator replays the payment
    PAYMENT_REVIEW --> CONFIRMED: operator confirms the charge
    PAYMENT_REVIEW --> PAYMENT_FAILED: operator cancels the order
    CONFIRMED --> [*]
    REJECTED --> [*]
    EXPIRED --> [*]
    PAYMENT_FAILED --> [*]
```

- `QUEUED` never reaches the database. The API keeps it in Redis for a day.
- An order cannot expire once its payment is requested. The queue may be slow, and the user paid in
  time.
- `PAYMENT_REVIEW` keeps the seat held, because the user may have been charged. It never ends by
  itself, and discarding the failed message does not end it either: an operator replays the payment or
  resolves the order.
- An order is not in review while a replay is charging it, so nobody can release its seat in the middle
  of a charge.

Seats move between `AVAILABLE`, `HELD` and `SOLD`.

## Kafka topics

| Topic | Key | Partitions | Retention | Producer | Consumer |
| --- | --- | --- | --- | --- | --- |
| `ticket.reservation.requested` | `seat_id` | 6 | 1 day | `api` | `reservation-worker` |
| `ticket.payment.requested` | `user_id` | 6 | 3 days | `outbox-relay` | `payment-worker` |
| `ticket.order.events` | `order_id` | 6 | 7 days | `outbox-relay` | `projector` |
| `event.seat.state` | `seat_id` | 6 | Compacted | `outbox-relay` | `projector` |
| `ticket.retry.5s` | original key | 3 | 1 day | Workers | `retry-worker` |
| `ticket.retry.30s` | original key | 3 | 1 day | Workers | `retry-worker` |
| `ticket.dlq` | original key | 3 | 14 days | Workers | `dlq-worker` |

Settings live in `src/ticketing/adapters/topics.py`. The replication factor is 1 locally. With 3 or
more, topics also require 2 replicas in sync.

- **Why `seat_id`?** Requests for one seat are processed one by one. With `event_id`, a popular
  event would use a single partition.
- **Why a compacted topic?** Kafka keeps the latest state of each seat, so the projector
  rebuilds the seat map from the topic alone. It reads the whole topic on every start.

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

`payment.requested` has one more field, `scenario`, only when a demo chooses the result of the
payment.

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

`users` holds the accounts, with their role and the hash of their password. `orders.user_id` has no
foreign key to it, because guests of the demo are not stored.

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

## Security

The [API guide](api.md#sessions-and-roles) lists the roles and what each one can do.

| Decision | Reason |
| --- | --- |
| Tokens are signed and not stored | Buying needs no extra query, even in a traffic spike |
| Admin endpoints also check the stored account | Taking a role away works at once |
| The user always comes from the token | Nobody can act as another user by changing a header |
| Passwords use Argon2id, two at a time | They resist theft, and a burst of logins cannot exhaust the memory |
| A wrong email takes as long as a wrong password | The login does not reveal who has an account |
| The token travels in a header, not in a cookie | Other web pages cannot send requests on behalf of the user |

Signing up does reveal whether an email has an account. Avoiding it needs email verification.

## Redis

Redis makes the API fast, and it never decides who gets a seat. PostgreSQL does.

| Data | Purpose | If it is lost |
| --- | --- | --- |
| Order status | Answers queries and feeds the live streams | Read from PostgreSQL. A queued order appears once it is processed |
| Seat map | Shows the seats of an event | Read from PostgreSQL. Restart the projector to fill it again |
| Queue | Tells users how many are in front of them | The position is not shown |
| Seat lock | Lets one request per seat enter the queue, for up to 10 seconds | More requests reach the worker, which rejects them |
| Request counts | Limit the bookings of each user, and the attempts to log in | The counts start again |

Order and seat updates carry a version, and Redis ignores the ones older than what it has.

All the live streams of an API process share one Redis connection, so the number
of buyers waiting is not limited by the connections to Redis.

## Metrics

The API serves them at `/metrics`, and each worker on `METRICS_PORT`. Docker Compose includes a
Prometheus server that collects them all.

| Metric | Meaning |
| --- | --- |
| `ticketing_http_requests_total` | Requests by method, route and status |
| `ticketing_http_request_seconds` | Time until the response starts |
| `ticketing_messages_produced_total` | Messages sent to Kafka, by topic and result |
| `ticketing_messages_consumed_total` | Records handled, by group, topic and outcome |
| `ticketing_message_processing_seconds` | Time to handle one record |
| `ticketing_messages_forwarded_total` | Failed records moved to a retry topic or the DLQ |
| `ticketing_consumer_lag` | Records waiting, by group and partition |
| `ticketing_outbox_delay_seconds` | Age of the oldest message waiting in the outbox |

A worker reports the lag of a partition after it reads its first record. For partitions without a
running worker, look at Kafka UI.

## Failures

| Failure | What happens |
| --- | --- |
| Temporary error, such as a gateway timeout | Retry after 5 seconds, then after 30, then DLQ |
| Unreadable message, broken rule or bug | Straight to the DLQ |
| PostgreSQL is down | The partition waits and tries again every second |
| Redis is down | The API answers `503` and the projector waits. The other workers continue |
| Kafka is down | Bookings answer `503`. Payments are saved and wait in the outbox |
| Kafka rejects a retry or DLQ message | The partition waits and the record is kept |

A database outage does not use the retry topics. Every message would fail, and all of them would end
up in the DLQ.

A dead worker is detected after 10 seconds, and its partitions move to the others.
