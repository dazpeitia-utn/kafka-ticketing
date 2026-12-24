"""Repositories written with SQLAlchemy Core.

They translate rows to entities explicitly, so the domain stays free of ORM state.
"""

from collections.abc import Sequence
from dataclasses import asdict
from datetime import datetime
from typing import Any
from uuid import UUID

from psycopg.errors import UniqueViolation
from sqlalchemy import ColumnElement, Row, Select, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection

from ticketing.adapters.message_codec import encode
from ticketing.adapters.outbound.db.tables import (
    ACTIVE_ORDER_PER_SEAT,
    ACTIVE_ORDER_PER_USER_EVENT,
    dead_letters,
    events,
    orders,
    outbox,
    payments,
    processed_events,
    seats,
    users,
)
from ticketing.application.errors import (
    ActiveOrderExistsError,
    ConcurrentUpdateError,
    EmailTakenError,
    GatewayReferenceUsedError,
    OrderAlreadyExistsError,
)
from ticketing.application.models import DeadLetter, DeadLetterStatus, OrderSummary, OrderView
from ticketing.domain.entities import (
    Order,
    Payment,
    RejectionReason,
    Seat,
    TicketedEvent,
    User,
    UserRole,
)
from ticketing.domain.events import Message
from ticketing.domain.state_machine import OrderStatus, PaymentStatus, SeatStatus
from ticketing.domain.value_objects import (
    Email,
    EventId,
    IdempotencyKey,
    Money,
    OrderId,
    PaymentId,
    SeatId,
    UserId,
)

_REJECTION_BY_INDEX: dict[str | None, RejectionReason] = {
    ACTIVE_ORDER_PER_SEAT.name: RejectionReason.SEAT_UNAVAILABLE,
    ACTIVE_ORDER_PER_USER_EVENT.name: RejectionReason.ACTIVE_ORDER_EXISTS,
}


class PostgresEventRepository:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def add(self, event: TicketedEvent) -> None:
        await self._connection.execute(
            insert(events).values(id=event.id, name=event.name, starts_at=event.starts_at)
        )

    async def get(self, event_id: EventId) -> TicketedEvent | None:
        row = (
            await self._connection.execute(select(events).where(events.c.id == event_id))
        ).one_or_none()
        return None if row is None else self._to_entity(row)

    async def list_by_date(self, limit: int) -> Sequence[TicketedEvent]:
        rows = await self._connection.execute(
            select(events).order_by(events.c.starts_at, events.c.id).limit(limit)
        )
        return [self._to_entity(row) for row in rows]

    @staticmethod
    def _to_entity(row: Row[Any]) -> TicketedEvent:
        return TicketedEvent(id=EventId(row.id), name=row.name, starts_at=row.starts_at)


class PostgresSeatRepository:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection
        self._loaded_versions: dict[SeatId, int] = {}

    async def add_all(self, new_seats: Sequence[Seat]) -> None:
        await self._connection.execute(
            insert(seats),
            [
                {
                    "id": seat.id,
                    "event_id": seat.event_id,
                    "label": seat.label,
                    "price_cents": seat.price.cents,
                    "status": seat.status,
                    "version": seat.version,
                }
                for seat in new_seats
            ],
        )

    async def list_by_event(self, event_id: EventId) -> Sequence[Seat]:
        rows = await self._connection.execute(select(seats).where(seats.c.event_id == event_id))
        return [self._to_entity(row) for row in rows]

    async def get(self, seat_id: SeatId) -> Seat | None:
        return await self._fetch(select(seats).where(seats.c.id == seat_id))

    async def get_for_update(self, seat_id: SeatId) -> Seat | None:
        # key_share: inserting an order for this seat must not wait for this lock.
        return await self._fetch(
            select(seats).where(seats.c.id == seat_id).with_for_update(key_share=True)
        )

    async def save(self, seat: Seat) -> None:
        result = await self._connection.execute(
            update(seats)
            .where(seats.c.id == seat.id, seats.c.version == self._loaded_versions[seat.id])
            .values(status=seat.status, version=seat.version)
        )
        if result.rowcount != 1:
            raise ConcurrentUpdateError(f"seat {seat.id} changed since it was loaded")
        self._loaded_versions[seat.id] = seat.version

    async def _fetch(self, query: Select[Any]) -> Seat | None:
        row = (await self._connection.execute(query)).one_or_none()
        return None if row is None else self._to_entity(row)

    def _to_entity(self, row: Row[Any]) -> Seat:
        seat = Seat(
            id=SeatId(row.id),
            event_id=EventId(row.event_id),
            label=row.label,
            price=Money(row.price_cents),
            status=SeatStatus(row.status),
            version=row.version,
        )
        self._loaded_versions[seat.id] = seat.version
        return seat


class PostgresOrderRepository:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection
        self._loaded_versions: dict[OrderId, int] = {}

    async def get(self, order_id: OrderId) -> Order | None:
        return await self._fetch(select(orders).where(orders.c.id == order_id))

    async def get_for_update(self, order_id: OrderId) -> Order | None:
        return await self._fetch(
            select(orders).where(orders.c.id == order_id).with_for_update(key_share=True)
        )

    async def list_by_user(self, user_id: UserId, limit: int) -> Sequence[OrderSummary]:
        return await self._list_summaries(
            orders.c.user_id == user_id, orders.c.created_at.desc(), limit
        )

    async def list_in_review(self, limit: int) -> Sequence[OrderSummary]:
        return await self._list_summaries(
            orders.c.status == OrderStatus.PAYMENT_REVIEW, orders.c.updated_at, limit
        )

    async def _list_summaries(
        self, condition: ColumnElement[bool], order_by: ColumnElement[Any], limit: int
    ) -> Sequence[OrderSummary]:
        rows = await self._connection.execute(
            select(
                orders,
                events.c.name.label("event_name"),
                events.c.starts_at.label("event_starts_at"),
                seats.c.label.label("seat_label"),
            )
            .join(events, events.c.id == orders.c.event_id)
            .join(seats, seats.c.id == orders.c.seat_id)
            .where(condition)
            .order_by(order_by, orders.c.id)
            .limit(limit)
        )
        return [
            OrderSummary(
                order=OrderView.of(self._to_entity(row)),
                event_name=row.event_name,
                event_starts_at=row.event_starts_at,
                seat_label=row.seat_label,
                amount_cents=row.amount_cents,
                idempotency_key=row.idempotency_key,
                created_at=row.created_at,
            )
            for row in rows
        ]

    async def lock_expired(self, now: datetime, limit: int) -> Sequence[Order]:
        rows = await self._connection.execute(
            select(orders)
            .where(orders.c.status == OrderStatus.PENDING_PAYMENT, orders.c.expires_at <= now)
            .order_by(orders.c.expires_at)
            .limit(limit)
            .with_for_update(key_share=True, skip_locked=True)
        )
        return [self._to_entity(row) for row in rows]

    async def add(self, order: Order) -> None:
        statement = (
            insert(orders)
            .values(
                id=order.id,
                user_id=order.user_id,
                event_id=order.event_id,
                seat_id=order.seat_id,
                idempotency_key=order.idempotency_key.value,
                amount_cents=order.amount.cents,
                created_at=order.created_at,
                **self._mutable_values(order),
            )
            # Checked before the other indexes, so a repeated order is never taken
            # for a conflict with a different one.
            .on_conflict_do_nothing(index_elements=[orders.c.id])
            .returning(orders.c.id)
        )
        try:
            async with self._connection.begin_nested():
                inserted_id = await self._connection.scalar(statement)
        except IntegrityError as error:
            if isinstance(error.orig, UniqueViolation):
                reason = _REJECTION_BY_INDEX.get(error.orig.diag.constraint_name)
                if reason is not None:
                    raise ActiveOrderExistsError(reason) from error
            raise
        if inserted_id is None:
            raise OrderAlreadyExistsError(f"order {order.id} is already stored")
        self._loaded_versions[order.id] = order.version

    async def save(self, order: Order) -> None:
        result = await self._connection.execute(
            update(orders)
            .where(orders.c.id == order.id, orders.c.version == self._loaded_versions[order.id])
            .values(**self._mutable_values(order))
        )
        if result.rowcount != 1:
            raise ConcurrentUpdateError(f"order {order.id} changed since it was loaded")
        self._loaded_versions[order.id] = order.version

    @staticmethod
    def _mutable_values(order: Order) -> dict[str, Any]:
        return {
            "status": order.status,
            "failure_reason": order.failure_reason,
            "expires_at": order.expires_at,
            "version": order.version,
            "updated_at": order.updated_at,
        }

    async def _fetch(self, query: Select[Any]) -> Order | None:
        row = (await self._connection.execute(query)).one_or_none()
        return None if row is None else self._to_entity(row)

    def _to_entity(self, row: Row[Any]) -> Order:
        order = Order(
            id=OrderId(row.id),
            user_id=UserId(row.user_id),
            event_id=EventId(row.event_id),
            seat_id=SeatId(row.seat_id),
            idempotency_key=IdempotencyKey(row.idempotency_key),
            amount=Money(row.amount_cents),
            status=OrderStatus(row.status),
            created_at=row.created_at,
            updated_at=row.updated_at,
            expires_at=row.expires_at,
            failure_reason=row.failure_reason,
            version=row.version,
        )
        self._loaded_versions[order.id] = order.version
        return order


class PostgresPaymentRepository:
    """Payments have no version: whoever changes one holds the lock on its order."""

    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def get_by_order(self, order_id: OrderId) -> Payment | None:
        row = (
            await self._connection.execute(select(payments).where(payments.c.order_id == order_id))
        ).one_or_none()
        if row is None:
            return None
        return Payment(
            id=PaymentId(row.id),
            order_id=OrderId(row.order_id),
            amount=Money(row.amount_cents),
            status=PaymentStatus(row.status),
            gateway_ref=row.gateway_ref,
            attempts=row.attempts,
        )

    async def add(self, payment: Payment) -> None:
        await self._connection.execute(
            insert(payments).values(
                id=payment.id,
                order_id=payment.order_id,
                amount_cents=payment.amount.cents,
                status=payment.status,
                gateway_ref=payment.gateway_ref,
                attempts=payment.attempts,
            )
        )

    async def save(self, payment: Payment) -> None:
        statement = (
            update(payments)
            .where(payments.c.id == payment.id)
            .values(
                status=payment.status,
                gateway_ref=payment.gateway_ref,
                attempts=payment.attempts,
                updated_at=func.now(),
            )
        )
        try:
            result = await self._connection.execute(statement)
        except IntegrityError as error:
            if (
                isinstance(error.orig, UniqueViolation)
                and error.orig.diag.constraint_name == "uq_payments_gateway_ref"
            ):
                raise GatewayReferenceUsedError(
                    f"{payment.gateway_ref} belongs to another payment"
                ) from error
            raise
        if result.rowcount != 1:
            raise ConcurrentUpdateError(f"payment {payment.id} does not exist")


class PostgresOutbox:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def add(self, message: Message) -> None:
        encoded = encode(message)
        await self._connection.execute(
            insert(outbox).values(
                message_id=message.message_id,
                topic=encoded.topic,
                partition_key=encoded.key,
                message_type=encoded.type,
                payload=encoded.payload,
            )
        )


class PostgresUserRepository:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def get(self, user_id: UserId) -> User | None:
        return await self._find(users.c.id == user_id)

    async def get_by_email(self, email: Email) -> User | None:
        return await self._find(users.c.email == email.value)

    async def add(self, user: User) -> None:
        added = await self._connection.execute(
            insert(users)
            .values(
                id=user.id,
                email=user.email.value,
                password_hash=user.password_hash,
                role=user.role,
                version=user.version,
            )
            .on_conflict_do_nothing(constraint="uq_users_email")
            .returning(users.c.id)
        )
        if added.one_or_none() is None:
            raise EmailTakenError("this email already has an account")

    async def save(self, user: User) -> None:
        saved = await self._connection.execute(
            update(users)
            .where(users.c.id == user.id, users.c.version == user.version - 1)
            .values(password_hash=user.password_hash, role=user.role, version=user.version)
            .returning(users.c.id)
        )
        if saved.one_or_none() is None:
            raise ConcurrentUpdateError(f"user {user.id} changed after it was loaded")

    async def _find(self, condition: ColumnElement[bool]) -> User | None:
        row = (await self._connection.execute(select(users).where(condition))).one_or_none()
        if row is None:
            return None
        return User(
            id=UserId(row.id),
            email=Email(row.email),
            password_hash=row.password_hash,
            role=UserRole(row.role),
            version=row.version,
        )


class PostgresInbox:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def register(self, consumer_group: str, message_id: UUID) -> bool:
        # If another transaction is registering the same message, this waits for it.
        inserted_id = await self._connection.scalar(
            insert(processed_events)
            .values(consumer_group=consumer_group, message_id=message_id)
            .on_conflict_do_nothing()
            .returning(processed_events.c.message_id)
        )
        return inserted_id is not None


class PostgresDeadLetterRepository:
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def add(self, dead_letter: DeadLetter) -> None:
        values = asdict(dead_letter)
        values["message_key"] = values.pop("key")
        await self._connection.execute(
            insert(dead_letters)
            .values(**values)
            .on_conflict_do_nothing(constraint="uq_dead_letters_origin")
        )

    async def get_for_update(self, dead_letter_id: UUID) -> DeadLetter | None:
        row = (
            await self._connection.execute(
                select(dead_letters).where(dead_letters.c.id == dead_letter_id).with_for_update()
            )
        ).one_or_none()
        return None if row is None else self._to_model(row)

    async def list_by_status(self, status: DeadLetterStatus, limit: int) -> Sequence[DeadLetter]:
        rows = await self._connection.execute(
            select(dead_letters)
            .where(dead_letters.c.status == status)
            .order_by(dead_letters.c.created_at, dead_letters.c.id)
            .limit(limit)
        )
        return [self._to_model(row) for row in rows]

    async def set_status(self, dead_letter_id: UUID, status: DeadLetterStatus) -> None:
        await self._connection.execute(
            update(dead_letters).where(dead_letters.c.id == dead_letter_id).values(status=status)
        )

    @staticmethod
    def _to_model(row: Row[Any]) -> DeadLetter:
        values = dict(row._mapping)
        values["key"] = values.pop("message_key")
        values["status"] = DeadLetterStatus(values["status"])
        return DeadLetter(**values)
