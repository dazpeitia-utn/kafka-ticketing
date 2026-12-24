"""The HTTP API with real PostgreSQL and Redis.

Kafka is replaced by ``Pipeline``, which passes each message straight to its use case.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.inbound.api.app import create_app
from ticketing.adapters.inbound.api.services import ApiServices
from ticketing.adapters.message_codec import decode, encode, to_bytes
from ticketing.adapters.outbound.db.tables import outbox
from ticketing.adapters.outbound.payment.simulated import SimulatedPaymentGateway
from ticketing.adapters.outbound.redis.admission import (
    RedisLockService,
    RedisRateLimiter,
    RedisWaitingRoom,
)
from ticketing.adapters.outbound.redis.read_models import (
    RedisOrderStatusStore,
    RedisSeatMapStore,
)
from ticketing.adapters.outbound.security.passwords import Argon2PasswordHasher
from ticketing.adapters.outbound.security.tokens import JwtTokenIssuer
from ticketing.application.errors import MessagePublishError, StorageUnavailableError
from ticketing.application.models import DeadLetter, DeadLetterStatus, Identity
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.use_cases.accounts import (
    GetAccount,
    LogIn,
    RequireRole,
    SaveAccount,
    Sessions,
    SignUp,
    StartGuestSession,
)
from ticketing.application.use_cases.create_event import CreateEvent
from ticketing.application.use_cases.dead_letters import (
    DiscardDeadLetter,
    ListDeadLetters,
    ReplayDeadLetter,
)
from ticketing.application.use_cases.payment_reviews import (
    CancelReviewedOrder,
    ConfirmReviewedOrder,
    ListPaymentReviews,
)
from ticketing.application.use_cases.process_payment import ProcessPayment
from ticketing.application.use_cases.project_state import ProjectOrderStatus, ProjectSeatState
from ticketing.application.use_cases.queries import (
    GetEvent,
    GetOrder,
    GetSeatMap,
    ListEvents,
    ListOrders,
    WatchOrder,
)
from ticketing.application.use_cases.release_expired_reservations import (
    ReleaseExpiredReservations,
)
from ticketing.application.use_cases.request_payment import RequestOrderPayment
from ticketing.application.use_cases.reserve_ticket import ReserveTicket
from ticketing.application.use_cases.submit_booking import SubmitBooking
from ticketing.domain.commands import RequestPayment, RequestReservation
from ticketing.domain.entities import User, UserRole
from ticketing.domain.events import Message, OrderStatusChanged, SeatStateChanged
from ticketing.domain.value_objects import Email, OrderId, UserId

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
TOKENS = JwtTokenIssuer("a secret that only the tests know")
PASSWORD = "four words are better"


def token(user: UUID, role: UserRole = UserRole.BUYER, version: int = 1) -> dict[str, str]:
    identity = Identity(user_id=UserId(user), role=role, version=version)
    return {"Authorization": f"Bearer {TOKENS.issue(identity, NOW + timedelta(hours=1))}"}


OPERATOR_ID = UserId(uuid4())
ADMIN = token(OPERATOR_ID, UserRole.OPERATOR)
HOLD = timedelta(seconds=120)


@dataclass
class FakeClock:
    time: datetime

    def now(self) -> datetime:
        return self.time


@dataclass
class Pipeline:
    engine: AsyncEngine
    use_cases: dict[type[Message], Callable[[Any], Any]] = field(default_factory=dict)
    queue: list[Message] = field(default_factory=list)
    replayed: list[DeadLetter] = field(default_factory=list)
    broken: bool = False

    async def publish(self, message: Message) -> None:
        if self.broken:
            raise MessagePublishError("kafka-1.internal is down")
        self.queue.append(message)

    async def replay(self, dead_letter: DeadLetter) -> None:
        self.replayed.append(dead_letter)

    async def run(self) -> None:
        """Process messages until none is left."""
        while True:
            async with self.engine.begin() as connection:
                pending = select(outbox).where(outbox.c.published_at.is_(None))
                rows = (await connection.execute(pending.order_by(outbox.c.id))).all()
                await connection.execute(update(outbox).values(published_at=outbox.c.created_at))
            messages = self.queue + [decode(to_bytes(row.payload)) for row in rows]
            self.queue = []
            if not messages:
                return
            for message in messages:
                # Through the wire format, as in Kafka.
                await self.use_cases[type(message)](decode(to_bytes(encode(message).payload)))


@dataclass
class Api:
    http: httpx.AsyncClient
    pipeline: Pipeline
    clock: FakeClock
    release_expired: ReleaseExpiredReservations
    checks: dict[str, Any]

    async def event(self, seats: int = 3) -> tuple[str, list[str]]:
        body = {
            "name": "Concert",
            "starts_at": "2026-06-01T21:00:00-03:00",
            "rows": 1,
            "seats_per_row": seats,
            "price_cents": 5000,
        }
        response = await self.http.post("/v1/admin/events", json=body, headers=ADMIN)
        assert response.status_code == 201, response.text
        event_id = response.json()["event_id"]
        await self.pipeline.run()
        seat_map = (await self.http.get(f"/v1/events/{event_id}/seats")).json()
        return event_id, [seat["seat_id"] for seat in seat_map]

    async def book(self, event_id: str, seat_id: str, user: UUID, key: str = "k") -> httpx.Response:
        return await self.http.post(
            "/v1/bookings",
            json={"event_id": event_id, "seat_id": seat_id},
            headers=as_user(user) | {"Idempotency-Key": key},
        )

    async def order(self, order_id: str, user: UUID) -> dict[str, Any]:
        response = await self.http.get(f"/v1/orders/{order_id}", headers=as_user(user))
        assert response.status_code == 200, response.text
        body: dict[str, Any] = response.json()
        return body

    async def pay(self, order_id: str, user: UUID, scenario: str | None = None) -> httpx.Response:
        body = None if scenario is None else {"scenario": scenario}
        path = f"/v1/orders/{order_id}/payment"
        return await self.http.post(path, headers=as_user(user), json=body)

    async def seat_statuses(self, event_id: str) -> list[str]:
        response = await self.http.get(f"/v1/events/{event_id}/seats")
        return [seat["status"] for seat in response.json()]


def as_user(user: UUID) -> dict[str, str]:
    return token(user)


def error(response: httpx.Response) -> tuple[int, str]:
    body = response.json()
    assert set(body) == {"code", "message", "details"}
    return response.status_code, body["code"]


@pytest.fixture
def demo_mode() -> bool:
    return True


@pytest.fixture
async def api(
    engine: AsyncEngine,
    new_uow: UnitOfWorkFactory,
    redis: Redis,
    namespace: str,
    now: datetime,
    demo_mode: bool,
) -> AsyncIterator[Api]:
    clock, pipeline = FakeClock(now), Pipeline(engine)
    statuses = RedisOrderStatusStore(redis, namespace)
    seat_map = RedisSeatMapStore(redis, namespace)
    room = RedisWaitingRoom(redis, namespace)
    locks = RedisLockService(redis, namespace)
    pipeline.use_cases = {
        RequestReservation: ReserveTicket(new_uow, clock, HOLD),
        RequestPayment: ProcessPayment(new_uow, SimulatedPaymentGateway(), clock),
        OrderStatusChanged: ProjectOrderStatus(statuses, room, locks),
        SeatStateChanged: ProjectSeatState(seat_map),
    }

    async def healthy() -> None:
        pass

    passwords = Argon2PasswordHasher()
    sessions = Sessions(TOKENS, clock, timedelta(hours=1))
    checks: dict[str, Any] = {"postgres": healthy, "redis": healthy, "kafka": healthy}

    @asynccontextmanager
    async def services() -> AsyncIterator[ApiServices]:
        yield ApiServices(
            sessions=sessions,
            sign_up=SignUp(new_uow, passwords, sessions),
            log_in=LogIn(
                new_uow, passwords, sessions, RedisRateLimiter(redis, 3, 60, f"{namespace}login:")
            ),
            start_guest_session=StartGuestSession(sessions, demo_mode),
            get_account=GetAccount(new_uow),
            require_role=RequireRole(new_uow),
            address_limiter=RedisRateLimiter(
                redis, limit=8, window_seconds=60, namespace=namespace
            ),
            submit_booking=SubmitBooking(
                pipeline,
                statuses,
                seat_map,
                locks,
                room,
                RedisRateLimiter(redis, limit=10, window_seconds=60, namespace=namespace),
                new_uow,
                clock,
            ),
            get_order=GetOrder(statuses, room, new_uow),
            list_orders=ListOrders(new_uow),
            watch_order=WatchOrder(statuses),
            request_payment=RequestOrderPayment(new_uow, clock, demo_mode),
            list_events=ListEvents(new_uow),
            get_event=GetEvent(new_uow),
            get_seat_map=GetSeatMap(seat_map, new_uow),
            create_event=CreateEvent(new_uow, clock),
            list_payment_reviews=ListPaymentReviews(new_uow),
            confirm_reviewed_order=ConfirmReviewedOrder(new_uow, clock),
            cancel_reviewed_order=CancelReviewedOrder(new_uow, clock),
            list_dead_letters=ListDeadLetters(new_uow),
            replay_dead_letter=ReplayDeadLetter(new_uow, pipeline),
            discard_dead_letter=DiscardDeadLetter(new_uow),
            readiness_checks=checks,
        )

    async with new_uow() as uow:
        await uow.users.add(
            User(
                id=OPERATOR_ID,
                email=Email("operator@example.com"),
                password_hash=await passwords.hash(PASSWORD),
                role=UserRole.OPERATOR,
            )
        )
        await uow.commit()
    app = create_app(services, ["https://shop.example"])
    transport = httpx.ASGITransport(app, raise_app_exceptions=False)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
    ):
        release = ReleaseExpiredReservations(new_uow, clock)
        yield Api(http, pipeline, clock, release, checks)


async def test_a_purchase_from_start_to_end(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    [listed] = (await api.http.get("/v1/events")).json()
    assert listed == {
        "event_id": event_id,
        "name": "Concert",
        "starts_at": "2026-06-02T00:00:00Z",
    }
    user = uuid4()

    booked = await api.book(event_id, seat, user)
    order_id = booked.json()["order_id"]
    assert (booked.status_code, booked.json()["status"]) == (202, "QUEUED")
    assert booked.headers["Location"] == f"/v1/orders/{order_id}"
    assert (await api.order(order_id, user))["queue_position"] == 1

    await api.pipeline.run()
    order = await api.order(order_id, user)
    assert (order["status"], order["queue_position"]) == ("PENDING_PAYMENT", None)
    assert order["expires_at"] == "2026-01-01T12:02:00Z"
    assert await api.seat_statuses(event_id) == ["HELD", "AVAILABLE", "AVAILABLE"]

    paid = await api.pay(order_id, user)
    assert (paid.status_code, paid.json()["status"]) == (202, "PAYMENT_PROCESSING")
    assert error(await api.pay(order_id, user)) == (409, "invalid_state")
    await api.pipeline.run()
    assert (await api.order(order_id, user))["status"] == "CONFIRMED"
    assert await api.seat_statuses(event_id) == ["SOLD", "AVAILABLE", "AVAILABLE"]


async def test_repeating_a_request_returns_the_same_order(api: Api) -> None:
    event_id, [seat, other, *_] = await api.event()
    user = uuid4()
    first = await asyncio.gather(*(api.book(event_id, seat, user) for _ in range(5)))
    assert {response.status_code for response in first} == {202}
    assert len({response.json()["order_id"] for response in first}) == 1
    assert len(api.pipeline.queue) == 1

    await api.pipeline.run()
    again = await api.book(event_id, seat, user)
    assert (again.status_code, again.json()["status"]) == (202, "PENDING_PAYMENT")
    assert error(await api.book(event_id, other, user)) == (409, "idempotency_key_reused")


async def test_only_one_request_per_seat_enters_the_queue(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    responses = await asyncio.gather(*(api.book(event_id, seat, uuid4()) for _ in range(20)))
    statuses = sorted(response.status_code for response in responses)
    assert statuses == [202] + [409] * 19
    assert len(api.pipeline.queue) == 1

    await api.pipeline.run()
    assert error(await api.book(event_id, seat, uuid4())) == (409, "seat_unavailable")


async def test_a_rejected_booking_lets_the_next_user_try(api: Api) -> None:
    event_id, [first, second, *_] = await api.event()
    greedy = uuid4()
    await api.book(event_id, first, greedy)
    await api.pipeline.run()

    rejected = await api.book(event_id, second, greedy, key="k2")
    await api.pipeline.run()
    order = await api.order(rejected.json()["order_id"], greedy)
    assert (order["status"], order["reason"]) == ("REJECTED", "ACTIVE_ORDER_EXISTS")
    assert (await api.book(event_id, second, uuid4())).status_code == 202


async def test_expired_orders_cannot_be_paid(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    order_id = (await api.book(event_id, seat, user)).json()["order_id"]
    assert error(await api.pay(order_id, user)) == (409, "invalid_state")  # Still queued.
    await api.pipeline.run()
    api.clock.time += HOLD
    assert error(await api.pay(order_id, user)) == (409, "reservation_expired")
    await api.release_expired()
    await api.pipeline.run()
    assert (await api.order(order_id, user))["status"] == "EXPIRED"
    assert (await api.seat_statuses(event_id))[0] == "AVAILABLE"


async def test_the_stream_sends_every_change_and_ends(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    order_id = (await api.book(event_id, seat, user)).json()["order_id"]
    async with asyncio.timeout(15):
        stream = asyncio.create_task(
            api.http.get(f"/v1/orders/{order_id}/stream", headers=as_user(user))
        )
        await asyncio.sleep(0.3)
        await api.pipeline.run()
        await api.pay(order_id, user)
        await api.pipeline.run()
        response = await stream

    assert response.headers["content-type"].startswith("text/event-stream")
    blocks = [block.split("\n") for block in response.text.strip().split("\n\n")]
    assert [lines[:2] for lines in blocks] == [[f"id: {n}", "event: order"] for n in range(4)]
    statuses = [json.loads(lines[2].removeprefix("data: "))["status"] for lines in blocks]
    assert statuses == ["QUEUED", "PENDING_PAYMENT", "PAYMENT_PROCESSING", "CONFIRMED"]


async def test_an_event_can_be_read_by_its_id(api: Api) -> None:
    event_id, _ = await api.event()
    [listed] = (await api.http.get("/v1/events")).json()
    assert (await api.http.get(f"/v1/events/{event_id}")).json() == listed
    missing = await api.http.get(f"/v1/events/{uuid4()}")
    assert error(missing) == (404, "event_not_found")


async def test_users_list_their_own_orders_newest_first(api: Api) -> None:
    first_event, [first_seat, *_] = await api.event()
    second_event, [_, second_seat, *_] = await api.event()
    user = uuid4()
    await api.book(first_event, first_seat, user, key="one")
    listing = await api.http.get("/v1/orders", headers=as_user(user))
    assert listing.json() == []  # Still queued.
    await api.pipeline.run()
    api.clock.time += timedelta(seconds=1)
    booked = await api.book(second_event, second_seat, user, key="two")
    await api.pipeline.run()

    orders = (await api.http.get("/v1/orders", headers=as_user(user))).json()
    assert [(order["seat_label"], order["idempotency_key"]) for order in orders] == [
        ("A-02", "two"),
        ("A-01", "one"),
    ]
    newest = orders[0]
    assert newest["order"] == await api.order(booked.json()["order_id"], user)
    assert (newest["event_name"], newest["amount_cents"]) == ("Concert", 5000)
    assert newest["event_starts_at"] == "2026-06-02T00:00:00Z"
    assert newest["created_at"] == "2026-01-01T12:00:01Z"

    limited = await api.http.get("/v1/orders?limit=1", headers=as_user(user))
    assert limited.json() == orders[:1]
    assert (await api.http.get("/v1/orders", headers=as_user(uuid4()))).json() == []
    assert error(await api.http.get("/v1/orders")) == (401, "unauthorized")


async def test_a_demo_can_choose_a_declined_payment(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    order_id = (await api.book(event_id, seat, user)).json()["order_id"]
    await api.pipeline.run()
    assert error(await api.pay(order_id, user, "FREE")) == (422, "invalid_request")
    assert (await api.pay(order_id, user, "DECLINED")).status_code == 202
    await api.pipeline.run()
    order = await api.order(order_id, user)
    assert (order["status"], order["reason"]) == ("PAYMENT_FAILED", "card_declined")
    assert (await api.seat_statuses(event_id))[0] == "AVAILABLE"


@pytest.mark.parametrize("demo_mode", [False])
async def test_without_demo_mode_nobody_chooses_the_result(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    order_id = (await api.book(event_id, seat, user)).json()["order_id"]
    await api.pipeline.run()
    assert error(await api.pay(order_id, user, "APPROVED")) == (403, "demo_mode_disabled")
    assert (await api.order(order_id, user))["status"] == "PENDING_PAYMENT"
    assert (await api.pay(order_id, user)).status_code == 202


async def test_orders_are_private(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    order_id = (await api.book(event_id, seat, uuid4())).json()["order_id"]
    await api.pipeline.run()
    stranger = as_user(uuid4())
    for method, path in (("GET", ""), ("GET", "/stream"), ("POST", "/payment")):
        response = await api.http.request(method, f"/v1/orders/{order_id}{path}", headers=stranger)
        assert error(response) == (404, "order_not_found")


async def test_reads_survive_an_empty_redis(api: Api, redis: Redis, namespace: str) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    order_id = (await api.book(event_id, seat, user)).json()["order_id"]
    await api.pipeline.run()
    async for key in redis.scan_iter(f"{namespace}*"):
        await redis.delete(key)

    assert (await api.order(order_id, user))["status"] == "PENDING_PAYMENT"
    assert await api.seat_statuses(event_id) == ["HELD", "AVAILABLE", "AVAILABLE"]
    assert error(await api.book(event_id, seat, uuid4())) == (409, "seat_unavailable")


async def test_an_old_key_returns_its_order_even_if_redis_forgot_it(
    api: Api, redis: Redis, namespace: str
) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    order_id = (await api.book(event_id, seat, user)).json()["order_id"]
    await api.pipeline.run()
    api.clock.time += HOLD
    await api.release_expired()
    await api.pipeline.run()
    async for key in redis.scan_iter(f"{namespace}*"):
        await redis.delete(key)

    again = (await api.book(event_id, seat, user)).json()
    assert (again["order_id"], again["status"]) == (order_id, "EXPIRED")
    assert api.pipeline.queue == []
    assert (await api.book(event_id, seat, uuid4())).status_code == 202


async def test_a_booking_that_kafka_rejects_can_be_sent_again(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    api.pipeline.broken = True
    failed = await api.book(event_id, seat, user)
    assert error(failed) == (503, "service_unavailable")
    assert "internal" not in failed.text

    api.pipeline.broken = False
    assert (await api.book(event_id, seat, uuid4())).status_code == 202


async def test_too_many_requests(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    user = uuid4()
    for _ in range(10):
        await api.book(event_id, seat, user)
    response = await api.book(event_id, seat, user)
    assert error(response) == (429, "rate_limited")
    assert 1 <= int(response.headers["Retry-After"]) <= 60


async def test_unknown_things_are_not_found(api: Api) -> None:
    event_id, [seat, *_] = await api.event()
    other_event, _ = await api.event()
    missing = str(uuid4())
    assert error(await api.http.get(f"/v1/events/{missing}/seats")) == (404, "event_not_found")
    assert error(await api.book(event_id, missing, uuid4())) == (404, "seat_not_found")
    assert error(await api.book(other_event, seat, uuid4())) == (404, "seat_not_found")
    assert error(await api.http.get("/nothing")) == (404, "not_found")


async def test_invalid_requests_name_the_field(api: Api) -> None:
    response = await api.http.post("/v1/bookings", json={"event_id": "x"}, headers=as_user(uuid4()))
    assert error(response) == (422, "invalid_request")
    fields = {detail["field"] for detail in response.json()["details"]}
    assert fields == {"header.Idempotency-Key", "body.event_id", "body.seat_id"}

    event_id, [seat, *_] = await api.event()
    assert error(await api.book(event_id, seat, uuid4(), key="  ")) == (422, "invalid_request")


async def test_an_account_can_sign_up_log_in_and_buy(api: Api) -> None:
    credentials = {"email": " Ana@Example.com", "password": PASSWORD}
    created = await api.http.post("/v1/auth/signup", json=credentials)
    assert created.status_code == 201
    user = created.json()["user"]
    assert (user["email"], user["role"]) == ("ana@example.com", "BUYER")
    again = await api.http.post("/v1/auth/signup", json=credentials)
    assert error(again) == (409, "email_taken")

    session = (await api.http.post("/v1/auth/login", json=credentials)).json()
    assert (session["user"], session["expires_at"]) == (user, "2026-01-01T13:00:00Z")
    headers = {"Authorization": f"Bearer {session['access_token']}"}
    assert (await api.http.get("/v1/auth/me", headers=headers)).json() == user

    event_id, [seat, *_] = await api.event()
    booked = await api.http.post(
        "/v1/bookings",
        json={"event_id": event_id, "seat_id": seat},
        headers=headers | {"Idempotency-Key": "k"},
    )
    assert (await api.order(booked.json()["order_id"], UUID(user["user_id"])))["queue_position"]

    api.clock.time += timedelta(hours=1)
    assert error(await api.http.get("/v1/orders", headers=headers)) == (401, "unauthorized")


async def test_nobody_can_choose_their_role(api: Api) -> None:
    body = {"email": "eve@example.com", "password": PASSWORD, "role": "OPERATOR"}
    created = await api.http.post("/v1/auth/signup", json=body)
    assert created.json()["user"]["role"] == "BUYER"
    short = await api.http.post("/v1/auth/signup", json=body | {"password": "short"})
    assert error(short) == (422, "invalid_request")
    assert "short" not in short.json()["details"][0]["message"].split()
    for email in ("eve", "eve@x", "a\u0000@example.com"):
        invalid = await api.http.post("/v1/auth/signup", json=body | {"email": email})
        assert error(invalid) == (422, "invalid_request")


async def test_wrong_credentials_look_the_same_and_are_limited(api: Api) -> None:
    async def log_in(email: str, password: str) -> httpx.Response:
        body = {"email": email, "password": password}
        return await api.http.post("/v1/auth/login", json=body)

    unknown = await log_in("nobody@example.com", PASSWORD)
    wrong = [await log_in("operator@example.com", "not the password") for _ in range(3)]
    assert error(unknown) == (401, "invalid_credentials")
    assert {response.text for response in wrong} == {unknown.text}

    blocked = await log_in("operator@example.com", PASSWORD)
    assert error(blocked) == (429, "rate_limited")
    assert int(blocked.headers["Retry-After"]) >= 1


async def test_one_address_cannot_create_sessions_without_limit(api: Api) -> None:
    answers = [(await api.http.post("/v1/auth/guest")).status_code for _ in range(9)]
    assert answers == [201] * 8 + [429]


async def test_a_guest_is_a_new_buyer_without_an_account(api: Api) -> None:
    first, second = [(await api.http.post("/v1/auth/guest")).json() for _ in range(2)]
    assert first["user"]["user_id"] != second["user"]["user_id"]
    headers = {"Authorization": f"Bearer {first['access_token']}"}
    assert first["user"] | {"email": None, "role": "BUYER"} == first["user"]
    assert (await api.http.get("/v1/auth/me", headers=headers)).json() == first["user"]
    assert (await api.http.get("/v1/orders", headers=headers)).json() == []


@pytest.mark.parametrize("demo_mode", [False])
async def test_guests_need_the_demo_mode(api: Api) -> None:
    assert error(await api.http.post("/v1/auth/guest")) == (403, "demo_mode_disabled")


async def test_private_endpoints_need_a_valid_token(api: Api) -> None:
    other_key = JwtTokenIssuer("a different secret, also long enough")
    operator = Identity(user_id=OPERATOR_ID, role=UserRole.OPERATOR, version=1)
    forged = other_key.issue(operator, NOW + timedelta(hours=1))
    for headers in (
        {},
        {"Authorization": "Bearer nonsense"},
        {"Authorization": f"Bearer {forged}"},
        {"X-User-Id": str(uuid4())},
    ):
        for path in ("/v1/orders", "/v1/auth/me", "/v1/admin/dead-letters"):
            response = await api.http.get(path, headers=headers)
            assert error(response) == (401, "unauthorized")
            assert response.headers["WWW-Authenticate"] == "Bearer"


async def test_each_role_has_its_own_endpoints(api: Api, new_uow: UnitOfWorkFactory) -> None:
    save_account = SaveAccount(new_uow, Argon2PasswordHasher())
    organizer = await save_account(Email("org@example.com"), PASSWORD, UserRole.ORGANIZER)
    as_organizer = token(organizer.id, UserRole.ORGANIZER)
    # An empty body reaches the validation only if the role is allowed.
    events, letters = "/v1/admin/events", "/v1/admin/dead-letters"
    assert (await api.http.post(events, headers=as_organizer, json={})).status_code == 422
    assert error(await api.http.get(letters, headers=as_organizer)) == (403, "forbidden")
    buyer = as_user(uuid4())
    assert error(await api.http.post(events, headers=buyer, json={})) == (403, "forbidden")
    assert (await api.http.get(letters, headers=ADMIN)).json() == []


async def test_changing_an_account_ends_its_staff_sessions(
    api: Api, new_uow: UnitOfWorkFactory
) -> None:
    save_account = SaveAccount(new_uow, Argon2PasswordHasher())
    email, path = Email("operator@example.com"), "/v1/admin/dead-letters"
    await save_account(email, PASSWORD, UserRole.OPERATOR)  # Nothing changes.
    assert (await api.http.get(path, headers=ADMIN)).status_code == 200

    changed = await save_account(email, "another long password", UserRole.OPERATOR)
    assert changed.id == OPERATOR_ID
    assert error(await api.http.get(path, headers=ADMIN)) == (401, "unauthorized")
    old = {"email": email.value, "password": PASSWORD}
    assert error(await api.http.post("/v1/auth/login", json=old)) == (401, "invalid_credentials")
    new = token(OPERATOR_ID, UserRole.OPERATOR, version=2)
    assert (await api.http.get(path, headers=new)).status_code == 200


async def test_dead_letters_can_be_listed_replayed_and_discarded(
    api: Api, new_uow: UnitOfWorkFactory, now: datetime
) -> None:
    letters = [
        DeadLetter(
            id=uuid4(),
            message_id=None,
            original_topic="ticket.payment.requested",
            original_partition=0,
            original_offset=offset,
            key=None,
            payload=b"\xff{}",
            headers={},
            error_type="MalformedMessageError",
            error_message=None,
            retry_count=0,
            status=DeadLetterStatus.PENDING,
            created_at=now + timedelta(seconds=offset),
        )
        for offset in range(2)
    ]
    async with new_uow() as uow:
        for letter in letters:
            await uow.dead_letters.add(letter)
        await uow.commit()
    path = "/v1/admin/dead-letters"
    first, second = (f"{path}/{letter.id}" for letter in letters)

    listed = (await api.http.get(path, headers=ADMIN)).json()
    assert [item["id"] for item in listed] == [str(letter.id) for letter in letters]
    assert listed[0]["payload"] == "�{}"
    assert (await api.http.post(f"{first}/replay", headers=ADMIN)).status_code == 204
    assert (await api.http.post(f"{second}/discard", headers=ADMIN)).status_code == 204
    assert [letter.id for letter in api.pipeline.replayed] == [letters[0].id]
    again = await api.http.post(f"{first}/replay", headers=ADMIN)
    assert error(again) == (409, "dead_letter_already_handled")
    unknown = await api.http.post(f"{path}/{uuid4()}/replay", headers=ADMIN)
    assert error(unknown) == (404, "dead_letter_not_found")
    assert (await api.http.get(path, headers=ADMIN)).json() == []


async def test_an_operator_resolves_payments_in_review(
    api: Api, new_uow: UnitOfWorkFactory
) -> None:
    event_id, seats = await api.event()
    buyers = [uuid4(), uuid4()]
    orders = [
        (await api.book(event_id, seat, user)).json()["order_id"]
        for seat, user in zip(seats, buyers, strict=False)
    ]
    await api.pipeline.run()
    for order_id, user in zip(orders, buyers, strict=True):
        await api.pay(order_id, user)
        async with new_uow() as uow:  # What the DLQ worker does.
            order = await uow.orders.get_for_update(OrderId(UUID(order_id)))
            assert order is not None
            payment = await uow.payments.get_by_order(order.id)
            assert payment is not None
            payment.mark_unknown()
            order.send_to_review("GatewayTimeoutError", api.clock.now())
            await uow.payments.save(payment)
            await uow.orders.save(order)
            await uow.commit()
        api.clock.time += timedelta(seconds=1)

    path = "/v1/admin/payment-reviews"
    assert error(await api.http.get(path)) == (401, "unauthorized")
    listed = (await api.http.get(path, headers=ADMIN)).json()
    assert [(item["order"]["order_id"], item["user_id"]) for item in listed] == [
        (order, str(user)) for order, user in zip(orders, buyers, strict=True)
    ]
    assert listed[0]["order"]["reason"] == "GatewayTimeoutError"

    confirm, cancel = f"{path}/{orders[0]}/confirm", f"{path}/{orders[1]}/cancel"
    blank = await api.http.post(confirm, headers=ADMIN, json={"gateway_ref": " "})
    assert error(blank) == (422, "invalid_request")
    confirmed = await api.http.post(confirm, headers=ADMIN, json={"gateway_ref": "ch_1"})
    assert (confirmed.status_code, confirmed.json()["status"]) == (200, "CONFIRMED")
    cancelled = await api.http.post(cancel, headers=ADMIN)
    assert cancelled.json()["reason"] == "CANCELLED_BY_OPERATOR"
    assert error(await api.http.post(cancel, headers=ADMIN)) == (409, "invalid_state")
    unknown = await api.http.post(f"{path}/{uuid4()}/cancel", headers=ADMIN)
    assert error(unknown) == (404, "order_not_found")

    await api.pipeline.run()
    assert await api.seat_statuses(event_id) == ["SOLD", "AVAILABLE", "AVAILABLE"]
    assert (await api.http.get(path, headers=ADMIN)).json() == []


async def test_health_readiness_and_metrics(api: Api) -> None:
    assert (await api.http.get("/health")).json() == {"status": "ok"}
    assert (await api.http.get("/ready")).json() == {
        "ready": True,
        "services": {"postgres": True, "redis": True, "kafka": True},
    }

    async def down() -> None:
        raise StorageUnavailableError("down")

    api.checks["redis"] = down
    response = await api.http.get("/ready")
    assert (response.status_code, response.json()["services"]["redis"]) == (503, False)

    await api.http.get(f"/v1/orders/{uuid4()}", headers=as_user(uuid4()))
    metrics = (await api.http.get("/metrics")).text
    assert 'route="/v1/orders/{order_id}",status="404"' in metrics


async def test_only_allowed_pages_can_call_the_api(api: Api) -> None:
    allowed = await api.http.get("/health", headers={"Origin": "https://shop.example"})
    other = await api.http.get("/health", headers={"Origin": "https://other.example"})
    assert allowed.headers["access-control-allow-origin"] == "https://shop.example"
    assert "access-control-allow-origin" not in other.headers


async def test_docs_are_served(api: Api) -> None:
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert (await api.http.get(path)).status_code == 200
