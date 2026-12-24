"""Many buyers compete for a few seats, through the real API.

Every buyer repeats some bookings and every payment, as an impatient user or a bad connection would.
At the end, the test reads all the orders back and fails if any seat was sold twice.

    uv run locust -f stress/locustfile.py --headless -u 200 -r 200 -t 60s

Run it in a single process, because the final check needs the orders of every buyer.
"""

import logging
import random
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import gevent
import httpx
import psycopg
from gevent.event import Event
from locust import FastHttpUser, between, events, task
from locust.exception import StopUser

FINAL = {"REJECTED", "CONFIRMED", "PAYMENT_FAILED", "EXPIRED"}
ACTIVE = {"PENDING_PAYMENT", "PAYMENT_PROCESSING", "PAYMENT_REVIEW", "CONFIRMED"}


@dataclass
class Sale:
    """What the test saw from outside."""

    event_id: str = ""
    everyone_ready: Event = field(default_factory=Event)
    buyers: list["Buyer"] = field(default_factory=list)
    finished: int = 0
    checked: bool = False
    answers: Counter[str] = field(default_factory=Counter)
    problems: list[str] = field(default_factory=list)


sale = Sale()
logging.getLogger("httpx").setLevel(logging.WARNING)  # One line per buyer at the end.


@events.init_command_line_parser.add_listener
def add_options(parser: Any) -> None:
    parser.add_argument("--seats", type=int, default=10, help="seats on sale, up to 99")
    parser.add_argument("--decline-rate", type=float, default=0, help="needs API_DEMO_MODE")
    parser.add_argument("--operator-email", default="operator@example.com")
    parser.add_argument(
        "--operator-password", default="local-operator", env_var="OPERATOR_PASSWORD"
    )
    parser.add_argument(
        "--database-url", default="", help="also count the charges stored in PostgreSQL"
    )


@events.spawning_complete.add_listener
def open_the_sale(**_: Any) -> None:
    sale.everyone_ready.set()


@contextmanager
def api(environment: Any) -> Iterator[httpx.Client]:
    """Client for the requests that are not part of the measurements."""
    with httpx.Client(base_url=environment.host or Buyer.host, timeout=30) as client:
        yield client


def bearer(session: Any) -> dict[str, str]:
    return {"Authorization": f"Bearer {session['access_token']}"}


class Buyer(FastHttpUser):
    host = "http://127.0.0.1:8000"
    wait_time = between(0.1, 0.5)
    concurrency = 4  # For the repeated requests.

    def on_start(self) -> None:
        with self.client.post("/v1/auth/guest", catch_response=True) as response:
            if response.status_code != 201:  # It needs API_DEMO_MODE.
                response.failure(f"status {response.status_code}")
                raise StopUser
            self.headers = bearer(response.json())
        sale.buyers.append(self)
        sale.everyone_ready.wait()

    @task
    def buy(self) -> None:
        seats = self.get(f"/v1/events/{sale.event_id}/seats", "GET /v1/events/{id}/seats")
        if seats is None:
            return
        if all(seat["status"] == "SOLD" for seat in seats):
            self.finish()
        free = [seat["seat_id"] for seat in seats if seat["status"] == "AVAILABLE"]
        if not free:
            return
        order_id = self.book(random.choice(free))
        if order_id is None:
            return
        status = self.wait_for(order_id, lambda status: status != "QUEUED")
        if status == "PENDING_PAYMENT":
            self.pay(order_id)
            status = self.wait_for(order_id, FINAL.__contains__)
        if status == "CONFIRMED":
            self.finish()

    def book(self, seat_id: str) -> str | None:
        """Return the order if the booking entered the queue."""
        headers = self.headers | {"Idempotency-Key": str(uuid4())}
        body = {"event_id": sale.event_id, "seat_id": seat_id}
        copies = random.choice([1, 1, 2, 3])
        answers = self.at_once(copies, "/v1/bookings", "POST /v1/bookings", headers, body)
        orders = {answer["order_id"] for status, answer in answers if status == 202}
        if len(orders) > 1:
            sale.problems.append(f"one idempotency key created {len(orders)} orders")
        return next(iter(orders), None)

    def pay(self, order_id: str) -> None:
        declined = random.random() < self.environment.parsed_options.decline_rate
        body = {"scenario": "DECLINED"} if declined else None
        path, name = f"/v1/orders/{order_id}/payment", "POST /v1/orders/{id}/payment"
        answers = self.at_once(2, path, name, self.headers, body)
        accepted = [status for status, _ in answers].count(202)
        if accepted != 1:
            sale.problems.append(f"order {order_id} accepted {accepted} payments")

    def wait_for(self, order_id: str, is_done: Callable[[str], bool]) -> str:
        while True:
            order = self.get(f"/v1/orders/{order_id}", "GET /v1/orders/{id}")
            if order is not None and is_done(order["status"]):
                return str(order["status"])
            gevent.sleep(0.25)

    def finish(self) -> None:
        sale.finished += 1
        if sale.finished == self.environment.parsed_options.num_users:
            gevent.spawn(self.environment.runner.quit)
        raise StopUser

    def get(self, path: str, name: str) -> Any:
        """Return the body, or ``None`` after recording the failure."""
        with self.client.get(
            path, name=name, headers=self.headers, catch_response=True
        ) as response:
            if response.status_code != 200:
                response.failure(f"status {response.status_code}")
                return None
            return response.json()

    def at_once(
        self, copies: int, path: str, name: str, headers: dict[str, str], body: Any
    ) -> list[tuple[int, Any]]:
        """Send the same request several times in parallel. 202, 409 and 429 are expected."""

        def send() -> tuple[int, Any]:
            with self.client.post(
                path, name=name, headers=headers, json=body, catch_response=True
            ) as response:
                status = response.status_code
                sale.answers[f"{name} {status}"] += 1
                if status not in (202, 409, 429):
                    response.failure(f"status {status}")
                    return status, None
                response.success()
                if status == 429:
                    gevent.sleep(int(response.headers["Retry-After"]))
                return status, response.json()

        return [job.get() for job in [gevent.spawn(send) for _ in range(copies)]]


@events.test_start.add_listener
def put_on_sale(environment: Any, **_: Any) -> None:
    options = environment.parsed_options
    with api(environment) as client:
        login = client.post(
            "/v1/auth/login",
            json={"email": options.operator_email, "password": options.operator_password},
        )
        login.raise_for_status()
        response = client.post(
            "/v1/admin/events",
            headers=bearer(login.json()),
            json={
                "name": f"Stress test {datetime.now(UTC):%Y-%m-%d %H:%M:%S}",
                "starts_at": (datetime.now(UTC) + timedelta(days=30)).isoformat(),
                "rows": 1,
                "seats_per_row": options.seats,
                "price_cents": 5000,
            },
        )
        response.raise_for_status()
        sale.event_id = response.json()["event_id"]


@events.test_stop.add_listener
def check_the_sale(environment: Any, **_: Any) -> None:
    options = environment.parsed_options
    active: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    confirmed = 0
    with api(environment) as client:
        for buyer in sale.buyers:
            orders = client.get("/v1/orders?limit=100", headers=buyer.headers)
            orders.raise_for_status()
            own = [item["order"] for item in orders.json()]
            statuses.update(order["status"] for order in own)
            active.update(order["seat_id"] for order in own if order["status"] in ACTIVE)
            bought = [order["status"] for order in own].count("CONFIRMED")
            confirmed += bought
            if bought > 1:
                sale.problems.append(f"one buyer got {bought} seats")
        response = client.get(f"/v1/events/{sale.event_id}/seats")
        response.raise_for_status()
        sold = [seat["status"] for seat in response.json()].count("SOLD")

    sale.problems += [
        f"seat {seat} has {count} buyers" for seat, count in active.items() if count > 1
    ]
    expected = min(options.seats, len(sale.buyers))
    if not confirmed == sold == expected:
        sale.problems.append(f"{expected} seats expected, {sold} sold, {confirmed} confirmed")
    if options.database_url:
        check_charges(options.database_url, confirmed)

    sale.checked = True
    print(f"\nBuyers: {len(sale.buyers)}. Seats: {options.seats}. Sold: {sold}.")
    print(f"Orders: {dict(statuses)}")
    for answer, count in sorted(sale.answers.items()):
        print(f"{count:6} {answer}")
    for problem, count in Counter(sale.problems).items():
        print(f"PROBLEM ({count}): {problem}")
    print("FAILED\n" if sale.problems else "OK: no seat sold twice, no order paid twice\n")


@events.quitting.add_listener
def set_exit_code(environment: Any, **_: Any) -> None:
    if not sale.checked:
        print("FAILED: the sale could not be checked. The errors are above.")
    if sale.problems or not sale.checked:
        environment.process_exit_code = 1


def check_charges(url: str, confirmed: int) -> None:
    """Compare the approved charges with the orders, without trusting the API."""
    with psycopg.connect(url) as connection:
        row = connection.execute(
            """
            SELECT count(*), count(DISTINCT o.seat_id), count(DISTINCT o.user_id)
            FROM payments p JOIN orders o ON o.id = p.order_id
            WHERE o.event_id = %s AND p.status = 'SUCCEEDED'
            """,
            [sale.event_id],
        ).fetchone()
    if row != (confirmed, confirmed, confirmed):
        sale.problems.append(f"{confirmed} orders, but charges, seats and buyers are {row}")
