# Sequence diagrams

These are the main flows. The [architecture](architecture.md) explains each component.

## 1. Successful purchase

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant API as API
    participant Kafka
    participant RW as Reservation worker
    participant DB as PostgreSQL
    participant Relay as Outbox relay
    participant PW as Payment worker
    participant Gateway as Payment gateway
    participant Projector
    participant Redis

    User->>API: Book a seat
    API->>Redis: Check the limit and the seat, lock it, save QUEUED
    API->>Kafka: ticket.reservation.requested, key seat_id
    Kafka-->>API: Acknowledged
    API-->>User: 202 Accepted with the order id
    User->>API: Follow the order live

    Kafka->>RW: Reservation requested
    RW->>DB: Save inbox, order, seat HELD and outbox in one transaction
    RW->>Kafka: Commit offset
    Relay->>DB: Read pending messages
    Relay->>Kafka: ticket.order.events PENDING_PAYMENT and event.seat.state HELD
    Kafka->>Projector: Order and seat changes
    Projector->>Redis: Save the new status and announce it
    Redis-->>API: Order changed
    API-->>User: PENDING_PAYMENT

    User->>API: Pay the order
    API->>DB: Save PAYMENT_PROCESSING, payment and outbox in one transaction
    Note over DB: The hold can no longer expire
    Relay->>Kafka: ticket.payment.requested, key user_id

    Kafka->>PW: Payment requested
    PW->>DB: Count the attempt
    PW->>Gateway: Charge with the payment id as idempotency key
    Gateway-->>PW: Approved
    PW->>DB: Save CONFIRMED, seat SOLD and outbox in one transaction
    PW->>Kafka: Commit offset
    Relay->>Kafka: ticket.order.events CONFIRMED and event.seat.state SOLD
    Kafka->>Projector: Order and seat changes
    Projector->>Redis: Save the new status and announce it
    API-->>User: CONFIRMED, and the stream ends
```

No database lock is held while the gateway answers.

## 2. Double booking and duplicate purchases

### Two users want the same seat

The API lets in one request per seat at a time, and answers `409` to the rest. If two get through,
they share the key `seat_id`, so one worker normally processes them one after the other. If they ever
run at the same time, the unique index decides.

```mermaid
sequenceDiagram
    autonumber
    participant A as Request of user A
    participant DB as PostgreSQL
    participant B as Request of user B

    A->>DB: Insert active order for seat 1
    B->>DB: Insert active order for seat 1
    Note over DB,B: The insert of B waits for the transaction of A
    A->>DB: Mark the seat HELD and commit
    DB-->>B: Violates uq_active_order_per_seat
    B->>DB: Save the order as REJECTED, SEAT_UNAVAILABLE
```

### One user sends several requests

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant Worker as Reservation worker
    participant DB as PostgreSQL

    User->>Worker: Seat 1 with idempotency key K1
    Worker->>DB: Insert order, id derived from user and K1
    DB-->>Worker: Saved

    alt Kafka delivers the same message again
        Worker->>DB: Register the message id in the inbox
        DB-->>Worker: Already there, nothing to do
    else The client retries with the same key K1
        Worker->>DB: Insert order with the same derived id
        DB-->>Worker: Order already exists, nothing to do
    else The user asks for seat 2 with a new key K2
        Worker->>DB: Insert active order for seat 2
        DB-->>Worker: Violates uq_active_order_per_user_event
        Worker->>DB: Save the order as REJECTED, ACTIVE_ORDER_EXISTS
    end
```

The diagram leaves out Kafka and the API to focus on the three protections.

## 3. Payment failures, retries and DLQ

```mermaid
sequenceDiagram
    autonumber
    participant Kafka
    participant PW as Payment worker
    participant Gateway as Payment gateway
    participant Retry as Retry worker
    participant DLQ as DLQ worker
    participant DB as PostgreSQL
    actor Operator

    Kafka->>PW: ticket.payment.requested
    PW->>Gateway: Charge
    Gateway--xPW: Timeout
    PW->>Kafka: ticket.retry.5s, retry_count 1
    PW->>Kafka: Commit offset and continue with other payments

    Kafka->>Retry: Message from ticket.retry.5s
    Note over Retry: Pauses the partition until not_before
    Retry->>Kafka: Back to ticket.payment.requested

    Kafka->>PW: Second attempt
    PW->>Gateway: Charge with the same payment id
    Gateway--xPW: Timeout
    PW->>Kafka: ticket.retry.30s, retry_count 2
    Kafka->>Retry: Message from ticket.retry.30s
    Retry->>Kafka: Back to ticket.payment.requested

    Kafka->>PW: Third attempt
    PW->>Gateway: Charge with the same payment id
    Gateway--xPW: Timeout
    PW->>Kafka: ticket.dlq with the error and original position

    Kafka->>DLQ: Failed message
    DLQ->>DB: Save dead letter and move the order to PAYMENT_REVIEW
    Note over DB: The seat stays HELD because the user may have been charged

    Operator->>DB: ticketing dlq list
    Operator->>Kafka: ticketing dlq replay
    Kafka->>PW: ticket.payment.requested with new retries
    PW->>DB: Move the order back to PAYMENT_PROCESSING
    PW->>Gateway: Charge with the same payment id
    Gateway-->>PW: Approved
    PW->>DB: Save CONFIRMED and seat SOLD
```

Instead of replaying, the operator can look for the charge in the gateway and resolve the order by
hand:

```mermaid
sequenceDiagram
    autonumber
    actor Operator
    participant API
    participant Gateway as Payment gateway
    participant DB as PostgreSQL

    Operator->>API: List payments in review
    API-->>Operator: Orders with their payment id
    Operator->>Gateway: Search for the payment id
    alt The charge exists
        Operator->>API: Confirm, with the gateway reference
        API->>DB: Save CONFIRMED, seat SOLD and outbox in one transaction
    else There is no charge, or it was refunded
        Operator->>API: Cancel
        API->>DB: Save PAYMENT_FAILED, seat AVAILABLE and outbox in one transaction
    else A replay is charging it
        API-->>Operator: 409 Conflict, nothing changes
    end
```

A declined card is an answer, not a failure. The order moves to `PAYMENT_FAILED` and the seat is
released at once, without retries.

## 4. Expired holds

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant API as API
    participant EW as Expiration worker
    participant DB as PostgreSQL
    participant Relay as Outbox relay
    participant Kafka

    loop Every second
        EW->>DB: Lock unpaid orders past expires_at, skipping locked rows
        alt There are expired orders
            EW->>DB: Save EXPIRED, seat AVAILABLE and outbox in one transaction
            Relay->>DB: Read pending messages
            Relay->>Kafka: ticket.order.events EXPIRED and event.seat.state AVAILABLE
        else None
            Note over EW: Wait for the next round
        end
    end

    User->>API: Pay after the deadline
    API->>DB: Lock and check the order
    DB-->>API: Hold expired
    API-->>User: 409 Conflict, nothing is charged
```

The order row is locked both to pay and to expire, so only one of them can win. Several expiration
workers can run at once, because each one skips the rows locked by the others.

## 5. Logging in and using a role

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant API
    participant Redis
    participant DB as PostgreSQL

    User->>API: Log in with email and password
    API->>Redis: Count the attempt
    API->>DB: Find the account
    alt Too many attempts
        API-->>User: 429 with Retry-After
    else Wrong email or password
        API-->>User: 401 invalid_credentials
    else Correct
        API-->>User: Signed token, valid for one hour
    end

    User->>API: Book a seat with the token
    Note over API: Check the signature and expiration, without queries
    API-->>User: 202 Accepted

    User->>API: Open an admin endpoint with the token
    API->>DB: Check the current role and version of the account
    alt The role allows it
        API-->>User: The answer
    else Another role
        API-->>User: 403 forbidden
    else The account changed
        API-->>User: 401, log in again
    end
```
