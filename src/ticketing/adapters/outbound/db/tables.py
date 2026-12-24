"""Table definitions. ``alembic check`` compares them with the migrations."""

from collections.abc import Iterable
from enum import StrEnum

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    LargeBinary,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

from ticketing.application.models import DeadLetterStatus
from ticketing.domain.state_machine import (
    ACTIVE_ORDER_STATUSES,
    OrderStatus,
    PaymentStatus,
    SeatStatus,
)

metadata = MetaData()


def _status_in(statuses: Iterable[StrEnum]) -> str:
    return f"status IN ({', '.join(f"'{status}'" for status in sorted(statuses))})"


def _timestamp(name: str) -> Column[object]:
    return Column(name, DateTime(timezone=True), nullable=False, server_default=func.now())


events = Table(
    "events",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("name", Text, nullable=False),
    Column("starts_at", DateTime(timezone=True), nullable=False),
    _timestamp("created_at"),
)

seats = Table(
    "seats",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("event_id", Uuid, ForeignKey("events.id"), nullable=False),
    Column("label", Text, nullable=False),
    Column("price_cents", Integer, nullable=False),
    Column("status", Text, nullable=False, server_default=SeatStatus.AVAILABLE),
    Column("version", BigInteger, nullable=False, server_default=text("0")),
    UniqueConstraint("event_id", "label", name="uq_seats_event_label"),
    # Target of the composite foreign key in orders.
    UniqueConstraint("event_id", "id", name="uq_seats_event_id"),
    CheckConstraint("price_cents >= 0", name="ck_seats_price"),
    CheckConstraint(_status_in(SeatStatus), name="ck_seats_status"),
)

orders = Table(
    "orders",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("user_id", Uuid, nullable=False),
    Column("event_id", Uuid, nullable=False),
    Column("seat_id", Uuid, nullable=False),
    Column("idempotency_key", Text, nullable=False),
    Column("status", Text, nullable=False),
    Column("amount_cents", Integer, nullable=False),
    Column("failure_reason", Text),
    Column("expires_at", DateTime(timezone=True)),
    Column("version", BigInteger, nullable=False),
    _timestamp("created_at"),
    _timestamp("updated_at"),
    ForeignKeyConstraint(
        ["event_id", "seat_id"], ["seats.event_id", "seats.id"], name="fk_orders_seat"
    ),
    UniqueConstraint("user_id", "idempotency_key", name="uq_orders_user_key"),
    CheckConstraint("amount_cents >= 0", name="ck_orders_amount"),
    CheckConstraint(_status_in(set(OrderStatus) - {OrderStatus.QUEUED}), name="ck_orders_status"),
    CheckConstraint(
        "status <> 'PENDING_PAYMENT' OR expires_at IS NOT NULL", name="ck_orders_pending_expires"
    ),
)

ACTIVE_ORDER_PER_SEAT = Index(
    "uq_active_order_per_seat",
    orders.c.seat_id,
    unique=True,
    postgresql_where=text(_status_in(ACTIVE_ORDER_STATUSES)),
)
ACTIVE_ORDER_PER_USER_EVENT = Index(
    "uq_active_order_per_user_event",
    orders.c.user_id,
    orders.c.event_id,
    unique=True,
    postgresql_where=text(_status_in(ACTIVE_ORDER_STATUSES)),
)
Index(
    "ix_orders_expiration",
    orders.c.expires_at,
    postgresql_where=text("status = 'PENDING_PAYMENT'"),
)
Index(
    "ix_orders_in_review",
    orders.c.updated_at,
    postgresql_where=text("status = 'PAYMENT_REVIEW'"),
)

payments = Table(
    "payments",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("order_id", Uuid, ForeignKey("orders.id"), nullable=False),
    Column("amount_cents", Integer, nullable=False),
    Column("status", Text, nullable=False),
    Column("gateway_ref", Text),
    Column("attempts", Integer, nullable=False, server_default=text("0")),
    _timestamp("created_at"),
    _timestamp("updated_at"),
    UniqueConstraint("order_id", name="uq_payments_order"),
    UniqueConstraint("gateway_ref", name="uq_payments_gateway_ref"),
    CheckConstraint("amount_cents >= 0", name="ck_payments_amount"),
    CheckConstraint(_status_in(PaymentStatus), name="ck_payments_status"),
)

users = Table(
    "users",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("email", Text, nullable=False),
    Column("password_hash", Text, nullable=False),
    Column("role", Text, nullable=False),
    Column("version", BigInteger, nullable=False, server_default=text("1")),
    _timestamp("created_at"),
    UniqueConstraint("email", name="uq_users_email"),
    CheckConstraint("role IN ('BUYER', 'OPERATOR', 'ORGANIZER')", name="ck_users_role"),
)

outbox = Table(
    "outbox",
    metadata,
    Column("id", BigInteger, Identity(always=True), primary_key=True),
    Column("message_id", Uuid, nullable=False),
    Column("topic", Text, nullable=False),
    Column("partition_key", Text, nullable=False),
    Column("message_type", Text, nullable=False),
    Column("payload", JSONB, nullable=False),
    Column("headers", JSONB, nullable=False, server_default=text("'{}'")),
    _timestamp("created_at"),
    Column("published_at", DateTime(timezone=True)),
    UniqueConstraint("message_id", name="uq_outbox_message"),
)
Index("ix_outbox_pending", outbox.c.id, postgresql_where=text("published_at IS NULL"))

processed_events = Table(
    "processed_events",
    metadata,
    Column("consumer_group", Text, primary_key=True),
    Column("message_id", Uuid, primary_key=True),
    _timestamp("processed_at"),
)

dead_letters = Table(
    "dead_letters",
    metadata,
    Column("id", Uuid, primary_key=True),
    Column("message_id", Uuid),
    Column("original_topic", Text, nullable=False),
    Column("original_partition", Integer, nullable=False),
    Column("original_offset", BigInteger, nullable=False),
    Column("message_key", LargeBinary),
    Column("payload", LargeBinary),
    Column("headers", JSONB, nullable=False),
    Column("error_type", Text, nullable=False),
    Column("error_message", Text),
    Column("retry_count", Integer, nullable=False),
    Column("status", Text, nullable=False, server_default=DeadLetterStatus.PENDING),
    _timestamp("created_at"),
    UniqueConstraint(
        "original_topic", "original_partition", "original_offset", name="uq_dead_letters_origin"
    ),
    CheckConstraint(_status_in(DeadLetterStatus), name="ck_dead_letters_status"),
)
Index("ix_dead_letters_status", dead_letters.c.status, dead_letters.c.created_at)
