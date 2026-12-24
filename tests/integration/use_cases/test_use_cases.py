"""Use cases against real PostgreSQL, with a scripted gateway and clock."""

import asyncio
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.tables import orders, outbox, processed_events
from ticketing.adapters.outbound.payment.simulated import SimulatedPaymentGateway
from ticketing.application.errors import (
    DeadLetterAlreadyHandledError,
    DeadLetterNotFoundError,
    GatewayReferenceUsedError,
    GatewayTimeoutError,
    OrderNotFoundError,
    SeatNotFoundError,
)
from ticketing.application.models import (
    ChargeApproved,
    ChargeDeclined,
    ChargeResult,
    DeadLetter,
    DeadLetterStatus,
    OrderView,
)
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.use_cases.dead_letters import (
    DiscardDeadLetter,
    HandleDeadLetter,
    ListDeadLetters,
    ReplayDeadLetter,
)
from ticketing.application.use_cases.payment_reviews import (
    CancelReviewedOrder,
    ConfirmReviewedOrder,
    ListPaymentReviews,
)
from ticketing.application.use_cases.process_payment import ProcessPayment
from ticketing.application.use_cases.release_expired_reservations import (
    ReleaseExpiredReservations,
)
from ticketing.application.use_cases.request_payment import RequestOrderPayment
from ticketing.application.use_cases.reserve_ticket import ReserveTicket
from ticketing.domain.commands import PaymentScenario, RequestPayment, RequestReservation
from ticketing.domain.entities import Order, Seat
from ticketing.domain.exceptions import InvalidStateTransitionError, ReservationExpiredError
from ticketing.domain.state_machine import OrderStatus, PaymentStatus, SeatStatus
from ticketing.domain.value_objects import (
    EventId,
    IdempotencyKey,
    Money,
    OrderId,
    PaymentId,
    SeatId,
    UserId,
    derive_order_id,
)

from ..conftest import SeedSeats
from ..helpers import load_seat, new_user

HOLD = timedelta(seconds=120)


@dataclass
class FakeClock:
    time: datetime

    def now(self) -> datetime:
        return self.time


@dataclass
class FakeGateway:
    """Approves by default. ``script`` holds the next answers."""

    script: list[ChargeResult | Exception] = field(default_factory=list)
    calls: list[PaymentId] = field(default_factory=list)

    async def charge(
        self, payment_id: PaymentId, amount: Money, scenario: PaymentScenario | None = None
    ) -> ChargeResult:
        self.calls.append(payment_id)
        await asyncio.sleep(0.01)
        answer = self.script.pop(0) if self.script else ChargeApproved(f"ref-{payment_id}")
        if isinstance(answer, Exception):
            raise answer
        return answer


@dataclass
class System:
    new_uow: UnitOfWorkFactory
    clock: FakeClock
    gateway: FakeGateway

    def __post_init__(self) -> None:
        self.reserve = ReserveTicket(self.new_uow, self.clock, HOLD)
        self.request_payment = RequestOrderPayment(self.new_uow, self.clock)
        self.pay = ProcessPayment(self.new_uow, self.gateway, self.clock)
        self.release_expired = ReleaseExpiredReservations(self.new_uow, self.clock)
        self.handle_dead_letter = HandleDeadLetter(self.new_uow, self.clock)
        self.confirm_review = ConfirmReviewedOrder(self.new_uow, self.clock)
        self.cancel_review = CancelReviewedOrder(self.new_uow, self.clock)

    async def command(
        self, seat_id: SeatId, user: UserId | None = None, key: str = "k"
    ) -> RequestReservation:
        user = user or new_user()
        async with self.new_uow() as uow:
            seat = await load_seat(uow, seat_id)
        return RequestReservation(
            occurred_at=self.clock.now(),
            order_id=derive_order_id(user, IdempotencyKey(key)),
            user_id=user,
            event_id=seat.event_id,
            seat_id=seat_id,
            idempotency_key=IdempotencyKey(key),
        )

    async def reserved(self, seat_id: SeatId) -> RequestPayment:
        """Reserve the seat and return the message that pays for it."""
        command = await self.command(seat_id)
        await self.reserve(command)
        return RequestPayment(
            occurred_at=self.clock.now(), order_id=command.order_id, user_id=command.user_id
        )

    async def paying(self, seat_id: SeatId) -> RequestPayment:
        """Reserve the seat and request its payment."""
        message = await self.reserved(seat_id)
        await self.request_payment(message.order_id, message.user_id)
        return message

    async def in_review(self, seat_id: SeatId) -> RequestPayment:
        """Reserve the seat and leave its payment without a known result."""
        message = await self.paying(seat_id)
        await self.handle_dead_letter(self.dead_letter(), message)
        return message

    async def order(self, order_id: OrderId) -> Order:
        async with self.new_uow() as uow:
            order = await uow.orders.get(order_id)
        assert order is not None
        return order

    async def seat(self, seat_id: SeatId) -> Seat:
        async with self.new_uow() as uow:
            return await load_seat(uow, seat_id)

    async def payment_status(self, order_id: OrderId) -> tuple[PaymentStatus, int]:
        async with self.new_uow() as uow:
            payment = await uow.payments.get_by_order(order_id)
        assert payment is not None
        return payment.status, payment.attempts

    def dead_letter(self, error_type: str = "GatewayTimeoutError") -> DeadLetter:
        return DeadLetter(
            id=uuid4(),
            message_id=uuid4(),
            original_topic="ticket.payment.requested",
            original_partition=0,
            original_offset=0,
            key=b"k",
            payload=b"{}",
            headers={},
            error_type=error_type,
            error_message=None,
            retry_count=2,
            status=DeadLetterStatus.PENDING,
            created_at=self.clock.now(),
        )


@pytest.fixture
def system(new_uow: UnitOfWorkFactory, now: datetime) -> System:
    return System(new_uow, FakeClock(now), FakeGateway())


async def count(engine: AsyncEngine, table: object) -> int:
    async with engine.connect() as connection:
        return await connection.scalar(select(func.count()).select_from(table)) or 0  # type: ignore[arg-type]


# --- Reservations


async def test_reserving_holds_the_seat_and_announces_it(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    command = await system.command(seat_id)
    await system.reserve(command)

    order = await system.order(command.order_id)
    assert (order.status, order.expires_at) == (OrderStatus.PENDING_PAYMENT, now + HOLD)
    assert (await system.seat(seat_id)).status is SeatStatus.HELD
    async with engine.connect() as connection:
        topics = (await connection.scalars(select(outbox.c.topic).order_by(outbox.c.id))).all()
    assert topics == ["ticket.order.events", "event.seat.state"]


async def test_a_repeated_message_changes_nothing(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    command = await system.command(seat_id)
    await system.reserve(command)
    await system.reserve(command)

    assert (await count(engine, orders), await count(engine, outbox)) == (1, 2)


async def test_the_same_purchase_in_two_messages_creates_one_order(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    [seat_id, other_seat] = await seed_seats(2)
    user = new_user()
    await system.reserve(await system.command(seat_id, user))
    await system.reserve(await system.command(seat_id, user))
    await system.reserve(await system.command(other_seat, user))  # Same key, free seat.

    assert (await count(engine, orders), await count(engine, outbox)) == (1, 2)
    assert await count(engine, processed_events) == 3
    assert (await system.seat(other_seat)).is_available


async def test_rejections_say_why(system: System, seed_seats: SeedSeats) -> None:
    taken, free = await seed_seats(2)
    owner = new_user()
    await system.reserve(await system.command(taken, owner))

    late = await system.command(taken)
    greedy = await system.command(free, owner, key="k2")
    await system.reserve(late)
    await system.reserve(greedy)

    late_order = await system.order(late.order_id)
    greedy_order = await system.order(greedy.order_id)
    assert (late_order.status, late_order.failure_reason) == ("REJECTED", "SEAT_UNAVAILABLE")
    assert (greedy_order.status, greedy_order.failure_reason) == (
        "REJECTED",
        "ACTIVE_ORDER_EXISTS",
    )
    assert (await system.seat(free)).is_available


async def test_an_unknown_seat_is_a_permanent_error(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    command = await system.command(seat_id)
    wrong_event = RequestReservation(
        occurred_at=command.occurred_at,
        order_id=command.order_id,
        user_id=command.user_id,
        event_id=EventId(uuid4()),
        seat_id=seat_id,
        idempotency_key=command.idempotency_key,
    )
    with pytest.raises(SeatNotFoundError):
        await system.reserve(wrong_event)
    assert await count(engine, processed_events) == 0  # So a replay is not ignored.


async def test_100_users_racing_for_10_seats(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    seat_ids = await seed_seats(10)
    commands = [await system.command(seat_ids[n % 10]) for n in range(100)]
    await asyncio.gather(*(system.reserve(command) for command in commands))

    async with engine.connect() as connection:
        statuses = (await connection.scalars(select(orders.c.status))).all()
    assert Counter(statuses) == {"PENDING_PAYMENT": 10, "REJECTED": 90}
    assert {(await system.seat(seat_id)).version for seat_id in seat_ids} == {1}


# --- Payments


async def test_an_approved_payment_sells_the_seat(system: System, seed_seats: SeedSeats) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    await system.pay(message)
    await system.pay(message)  # Delivered again after it was completed.

    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED
    assert (await system.seat(seat_id)).status is SeatStatus.SOLD
    assert await system.payment_status(message.order_id) == (PaymentStatus.SUCCEEDED, 1)
    assert len(system.gateway.calls) == 1


async def test_a_declined_payment_frees_the_seat(system: System, seed_seats: SeedSeats) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    system.gateway.script = [ChargeDeclined("no_funds")]
    await system.pay(message)

    order = await system.order(message.order_id)
    assert (order.status, order.failure_reason) == (OrderStatus.PAYMENT_FAILED, "no_funds")
    assert (await system.seat(seat_id)).is_available


async def test_retries_reuse_the_payment_id_and_never_lose_the_seat(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    system.gateway.script = [GatewayTimeoutError("slow")]
    with pytest.raises(GatewayTimeoutError):
        await system.pay(message)
    assert (await system.order(message.order_id)).status is OrderStatus.PAYMENT_PROCESSING

    system.clock.time += HOLD * 2
    assert await system.release_expired() == 0
    await system.pay(message)

    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED
    assert len(system.gateway.calls) == 2
    assert len(set(system.gateway.calls)) == 1


async def test_the_same_payment_processed_twice_at_once_closes_once(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    before = await count(engine, outbox)
    await asyncio.gather(*(system.pay(message) for _ in range(5)))

    assert len(set(system.gateway.calls)) == 1
    assert (await system.seat(seat_id)).version == 2
    # Confirmed and sold: each is announced once.
    assert await count(engine, outbox) - before == 2


async def test_requesting_the_payment_in_time_is_enough(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    system.clock.time += HOLD * 2  # The worker was slow or down.

    assert await system.release_expired() == 0
    await system.pay(message)
    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED


async def test_an_expired_order_cannot_be_paid(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.reserved(seat_id)
    before = await count(engine, outbox)
    system.clock.time += HOLD
    with pytest.raises(ReservationExpiredError):
        await system.request_payment(message.order_id, message.user_id)
    await system.pay(message)  # Not even if the message exists.

    assert system.gateway.calls == []
    assert await count(engine, outbox) == before
    assert await system.release_expired() == 1
    with pytest.raises(InvalidStateTransitionError):
        await system.request_payment(message.order_id, message.user_id)


async def test_a_double_click_requests_one_payment(
    system: System, engine: AsyncEngine, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.reserved(seat_id)
    before = await count(engine, outbox)
    results = await asyncio.gather(
        *(system.request_payment(message.order_id, message.user_id) for _ in range(2)),
        return_exceptions=True,
    )

    assert {type(result) for result in results} == {OrderView, InvalidStateTransitionError}
    assert await count(engine, outbox) == before + 2  # New status and payment command.


async def test_nobody_can_pay_for_another_users_order(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.reserved(seat_id)
    with pytest.raises(OrderNotFoundError):
        await system.request_payment(message.order_id, new_user())
    with pytest.raises(OrderNotFoundError):
        await system.pay(
            RequestPayment(
                occurred_at=system.clock.now(), order_id=message.order_id, user_id=new_user()
            )
        )
    assert (await system.order(message.order_id)).status is OrderStatus.PENDING_PAYMENT


# --- Expiration


async def test_expired_seats_can_be_sold_again(system: System, seed_seats: SeedSeats) -> None:
    [seat_id] = await seed_seats(1)
    expired = await system.reserved(seat_id)
    system.clock.time += HOLD
    results = await asyncio.gather(*(system.release_expired() for _ in range(3)))
    assert sum(results) == 1
    assert (await system.order(expired.order_id)).status is OrderStatus.EXPIRED

    message = await system.paying(seat_id)
    await system.pay(message)
    assert (await system.seat(seat_id)).status is SeatStatus.SOLD


# --- Dead letters


async def test_exhausted_payments_go_to_review_and_a_replay_resolves_them(
    system: System, new_uow: UnitOfWorkFactory, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    system.gateway.script = [GatewayTimeoutError("slow")]
    with pytest.raises(GatewayTimeoutError):
        await system.pay(message)

    letter = system.dead_letter()
    await system.handle_dead_letter(letter, message)
    await system.handle_dead_letter(letter, message)  # Delivered twice.

    order = await system.order(message.order_id)
    assert (order.status, order.failure_reason) == ("PAYMENT_REVIEW", "GatewayTimeoutError")
    assert (await system.payment_status(message.order_id))[0] is PaymentStatus.UNKNOWN
    assert (await system.seat(seat_id)).status is SeatStatus.HELD
    assert await ListDeadLetters(new_uow)() == [letter]

    await system.pay(message)  # What the worker does when the message is replayed.
    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED
    assert len(set(system.gateway.calls)) == 1


async def test_a_simulated_outage_ends_once_the_order_is_in_review(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = replace(await system.paying(seat_id), scenario=PaymentScenario.TIMEOUT)
    pay = ProcessPayment(system.new_uow, SimulatedPaymentGateway(), system.clock)
    for _ in range(3):  # The first attempt and its retries.
        with pytest.raises(GatewayTimeoutError):
            await pay(message)
    await system.handle_dead_letter(system.dead_letter(), message)

    await pay(message)  # Replayed by an operator.
    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED
    assert (await system.seat(seat_id)).status is SeatStatus.SOLD


async def test_an_operator_confirms_a_charge_found_in_the_gateway(
    system: System, seed_seats: SeedSeats
) -> None:
    first, second = await seed_seats(2)
    message, other = await system.in_review(first), await system.in_review(second)
    reviews = await ListPaymentReviews(system.new_uow)(10)
    assert {item.order.order_id for item in reviews} == {message.order_id, other.order_id}

    view = await system.confirm_review(message.order_id, "ch_1")
    assert (view.status, view.reason) == (OrderStatus.CONFIRMED, None)
    assert (await system.payment_status(message.order_id))[0] is PaymentStatus.SUCCEEDED
    assert (await system.seat(first)).status is SeatStatus.SOLD

    with pytest.raises(GatewayReferenceUsedError):
        await system.confirm_review(other.order_id, "ch_1")
    assert (await system.order(other.order_id)).status is OrderStatus.PAYMENT_REVIEW
    [left] = await ListPaymentReviews(system.new_uow)(10)
    assert left.order.order_id == other.order_id


async def test_a_cancelled_review_frees_the_seat_and_is_never_charged(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.in_review(seat_id)
    view = await system.cancel_review(message.order_id)
    assert (view.status, view.reason) == (OrderStatus.PAYMENT_FAILED, "CANCELLED_BY_OPERATOR")
    assert (await system.seat(seat_id)).status is SeatStatus.AVAILABLE

    await system.pay(message)  # Someone replays the message later.
    assert system.gateway.calls == []
    await system.reserved(seat_id)  # Another user can buy the seat.
    for resolve in (
        system.cancel_review(message.order_id),
        system.confirm_review(message.order_id, "ch_1"),
    ):
        with pytest.raises(InvalidStateTransitionError):
            await resolve


async def test_only_orders_in_review_can_be_resolved(system: System, seed_seats: SeedSeats) -> None:
    first, second = await seed_seats(2)
    unpaid, paying = await system.reserved(first), await system.paying(second)
    for message in (unpaid, paying):
        with pytest.raises(InvalidStateTransitionError):
            await system.cancel_review(message.order_id)
        with pytest.raises(InvalidStateTransitionError):
            await system.confirm_review(message.order_id, "ch_1")
    with pytest.raises(OrderNotFoundError):
        await system.cancel_review(OrderId(uuid4()))


async def test_a_seat_is_not_released_while_a_replay_charges_it(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.in_review(seat_id)

    class SlowGateway(FakeGateway):
        async def charge(
            self, payment_id: PaymentId, amount: Money, scenario: PaymentScenario | None = None
        ) -> ChargeResult:
            with pytest.raises(InvalidStateTransitionError):
                await system.cancel_review(message.order_id)
            return await super().charge(payment_id, amount, scenario)

    await ProcessPayment(system.new_uow, SlowGateway(), system.clock)(message)
    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED
    assert (await system.seat(seat_id)).status is SeatStatus.SOLD


async def test_a_replay_that_fails_again_returns_to_review(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.in_review(seat_id)
    system.gateway.script = [GatewayTimeoutError("still slow")]
    with pytest.raises(GatewayTimeoutError):
        await system.pay(message)
    assert (await system.order(message.order_id)).status is OrderStatus.PAYMENT_PROCESSING

    await system.handle_dead_letter(replace(system.dead_letter(), original_offset=1), message)
    assert (await system.order(message.order_id)).status is OrderStatus.PAYMENT_REVIEW
    assert (await system.payment_status(message.order_id))[0] is PaymentStatus.UNKNOWN
    assert (await system.seat(seat_id)).status is SeatStatus.HELD


async def test_a_dead_letter_does_not_touch_a_finished_order(
    system: System, seed_seats: SeedSeats
) -> None:
    [seat_id] = await seed_seats(1)
    message = await system.paying(seat_id)
    await system.pay(message)
    await system.handle_dead_letter(system.dead_letter(), message)
    assert (await system.order(message.order_id)).status is OrderStatus.CONFIRMED


async def test_dead_letters_are_replayed_or_discarded_only_once(
    system: System, new_uow: UnitOfWorkFactory
) -> None:
    replayed: list[DeadLetter] = []

    class Replayer:
        async def replay(self, dead_letter: DeadLetter) -> None:
            replayed.append(dead_letter)

    letter = system.dead_letter()
    await system.handle_dead_letter(letter, None)
    replay = ReplayDeadLetter(new_uow, Replayer())
    results = await asyncio.gather(replay(letter.id), replay(letter.id), return_exceptions=True)

    assert replayed == [letter]
    assert {type(result) for result in results} == {type(None), DeadLetterAlreadyHandledError}
    with pytest.raises(DeadLetterAlreadyHandledError):
        await DiscardDeadLetter(new_uow)(letter.id)
    with pytest.raises(DeadLetterNotFoundError):
        await replay(uuid4())
    assert await ListDeadLetters(new_uow)() == []
