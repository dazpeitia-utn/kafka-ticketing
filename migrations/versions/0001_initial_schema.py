"""Initial schema."""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

STATEMENTS = (
    """
    CREATE TABLE events (
        id         uuid PRIMARY KEY,
        name       text NOT NULL,
        starts_at  timestamptz NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE seats (
        id          uuid PRIMARY KEY,
        event_id    uuid NOT NULL REFERENCES events (id),
        label       text NOT NULL,
        price_cents integer NOT NULL,
        status      text NOT NULL DEFAULT 'AVAILABLE',
        version     bigint NOT NULL DEFAULT 0,
        CONSTRAINT uq_seats_event_label UNIQUE (event_id, label),
        CONSTRAINT uq_seats_event_id UNIQUE (event_id, id),
        CONSTRAINT ck_seats_price CHECK (price_cents >= 0),
        CONSTRAINT ck_seats_status CHECK (status IN ('AVAILABLE', 'HELD', 'SOLD'))
    )
    """,
    """
    CREATE TABLE orders (
        id              uuid PRIMARY KEY,
        user_id         uuid NOT NULL,
        event_id        uuid NOT NULL,
        seat_id         uuid NOT NULL,
        idempotency_key text NOT NULL,
        status          text NOT NULL,
        amount_cents    integer NOT NULL,
        failure_reason  text,
        expires_at      timestamptz,
        version         bigint NOT NULL,
        created_at      timestamptz NOT NULL DEFAULT now(),
        updated_at      timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT fk_orders_seat
            FOREIGN KEY (event_id, seat_id) REFERENCES seats (event_id, id),
        CONSTRAINT uq_orders_user_key UNIQUE (user_id, idempotency_key),
        CONSTRAINT ck_orders_amount CHECK (amount_cents >= 0),
        CONSTRAINT ck_orders_status CHECK (status IN (
            'REJECTED', 'PENDING_PAYMENT', 'PAYMENT_PROCESSING', 'PAYMENT_REVIEW',
            'CONFIRMED', 'PAYMENT_FAILED', 'EXPIRED'
        )),
        CONSTRAINT ck_orders_pending_expires
            CHECK (status <> 'PENDING_PAYMENT' OR expires_at IS NOT NULL)
    )
    """,
    # These two indexes are what prevents overselling and double purchases.
    """
    CREATE UNIQUE INDEX uq_active_order_per_seat ON orders (seat_id)
    WHERE status IN ('PENDING_PAYMENT', 'PAYMENT_PROCESSING', 'PAYMENT_REVIEW', 'CONFIRMED')
    """,
    """
    CREATE UNIQUE INDEX uq_active_order_per_user_event ON orders (user_id, event_id)
    WHERE status IN ('PENDING_PAYMENT', 'PAYMENT_PROCESSING', 'PAYMENT_REVIEW', 'CONFIRMED')
    """,
    """
    CREATE INDEX ix_orders_expiration ON orders (expires_at) WHERE status = 'PENDING_PAYMENT'
    """,
    """
    CREATE TABLE payments (
        id           uuid PRIMARY KEY,
        order_id     uuid NOT NULL REFERENCES orders (id),
        amount_cents integer NOT NULL,
        status       text NOT NULL,
        gateway_ref  text,
        attempts     integer NOT NULL DEFAULT 0,
        created_at   timestamptz NOT NULL DEFAULT now(),
        updated_at   timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT uq_payments_order UNIQUE (order_id),
        CONSTRAINT uq_payments_gateway_ref UNIQUE (gateway_ref),
        CONSTRAINT ck_payments_amount CHECK (amount_cents >= 0),
        CONSTRAINT ck_payments_status
            CHECK (status IN ('PROCESSING', 'SUCCEEDED', 'DECLINED', 'UNKNOWN'))
    )
    """,
    """
    CREATE TABLE outbox (
        id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        message_id    uuid NOT NULL,
        topic         text NOT NULL,
        partition_key text NOT NULL,
        message_type  text NOT NULL,
        payload       jsonb NOT NULL,
        headers       jsonb NOT NULL DEFAULT '{}',
        created_at    timestamptz NOT NULL DEFAULT now(),
        published_at  timestamptz,
        CONSTRAINT uq_outbox_message UNIQUE (message_id)
    )
    """,
    """
    CREATE INDEX ix_outbox_pending ON outbox (id) WHERE published_at IS NULL
    """,
    """
    CREATE TABLE processed_events (
        consumer_group text NOT NULL,
        message_id     uuid NOT NULL,
        processed_at   timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (consumer_group, message_id)
    )
    """,
    """
    CREATE TABLE dead_letters (
        id                 uuid PRIMARY KEY,
        message_id         uuid,
        original_topic     text NOT NULL,
        original_partition integer NOT NULL,
        original_offset    bigint NOT NULL,
        message_key        bytea,
        payload            bytea,
        headers            jsonb NOT NULL,
        error_type         text NOT NULL,
        error_message      text,
        retry_count        integer NOT NULL,
        status             text NOT NULL DEFAULT 'PENDING',
        created_at         timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT uq_dead_letters_origin
            UNIQUE (original_topic, original_partition, original_offset),
        CONSTRAINT ck_dead_letters_status
            CHECK (status IN ('PENDING', 'REPLAYED', 'DISCARDED'))
    )
    """,
    """
    CREATE INDEX ix_dead_letters_status ON dead_letters (status, created_at)
    """,
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP TABLE dead_letters, processed_events, outbox, payments, orders, seats, events")
