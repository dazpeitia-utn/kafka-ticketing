"""Request and response bodies. Their descriptions and examples appear in Swagger."""

from datetime import UTC, datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import AfterValidator, AwareDatetime, BaseModel, ConfigDict, Field, SecretStr

from ticketing.application.models import (
    Account,
    DeadLetter,
    DeadLetterStatus,
    OrderSummary,
    OrderView,
    SeatView,
    Session,
)
from ticketing.domain.commands import PaymentScenario
from ticketing.domain.entities import TicketedEvent, UserRole
from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import (
    MAX_PASSWORD_LENGTH,
    MIN_PASSWORD_LENGTH,
    Email,
    derive_payment_id,
)

_EVENT_ID = "0d7f4c1e-8a53-4b36-9f0e-2f1c7d5b8a10"
_SEAT_ID = "5b1e2c9a-3f47-4d18-8c6b-7a9d0e4f2b31"
_ORDER_ID = "e3a1b7c4-92d5-5f60-a8e2-4c6b1d9f7053"
_USER_ID = "3b0e8f0e-61c9-4f0e-8d0a-6f1f4c7f2c02"
_PAYMENT_ID = "6d0f2b8e-4c1a-5e97-b3f8-0a7c5d2e9146"
_DEAD_LETTER_ID = "91c4e6d2-7b08-4a5f-b3d1-6e2f8a0c5d74"
_TIME = "2026-06-01T21:00:00Z"

# PostgreSQL returns dates in the time zone of its server.
UtcDatetime = Annotated[datetime, AfterValidator(lambda moment: moment.astimezone(UTC))]
EventIdField = Annotated[UUID, Field(description="Event", examples=[_EVENT_ID])]
SeatIdField = Annotated[UUID, Field(description="Seat", examples=[_SEAT_ID])]


EmailField = Annotated[
    str,
    Field(
        max_length=Email.MAX_LENGTH,
        description="Email of the account. Upper and lower case are the same",
        examples=["ana@example.com"],
    ),
]


class SignUpRequest(BaseModel):
    email: EmailField
    password: SecretStr = Field(
        min_length=MIN_PASSWORD_LENGTH,
        max_length=MAX_PASSWORD_LENGTH,
        description="A long phrase is better than a short password with symbols",
        examples=["four words are better"],
    )


class LogInRequest(BaseModel):
    email: EmailField
    password: SecretStr = Field(
        max_length=MAX_PASSWORD_LENGTH,
        description="Password of the account",
        examples=["four words are better"],
    )


class AccountResponse(BaseModel):
    user_id: UUID = Field(description="User", examples=[_USER_ID])
    email: str | None = Field(
        description="Email of the account, or `null` for a guest", examples=["ana@example.com"]
    )
    role: UserRole = Field(
        description=(
            "`BUYER`: books and pays. `ORGANIZER`: also creates events. "
            "`OPERATOR`: also handles failed messages and payments in review"
        ),
        examples=["BUYER"],
    )

    @classmethod
    def of(cls, account: Account) -> Self:
        email = None if account.email is None else account.email.value
        return cls(user_id=account.user_id, email=email, role=account.role)


class SessionResponse(BaseModel):
    access_token: str = Field(
        description="Send it as `Authorization: Bearer <token>`. Do not depend on its content",
        examples=["eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIuLi4ifQ.c2lnbmF0dXJl"],
    )
    token_type: Literal["bearer"] = Field(
        default="bearer", description="Always `bearer`", examples=["bearer"]
    )
    expires_at: UtcDatetime = Field(
        description="When the token stops working. Log in again then", examples=[_TIME]
    )
    user: AccountResponse = Field(
        description="Account of the token",
        examples=[{"user_id": _USER_ID, "email": "ana@example.com", "role": "BUYER"}],
    )

    @classmethod
    def of(cls, session: Session) -> Self:
        return cls(
            access_token=session.token,
            expires_at=session.expires_at,
            user=AccountResponse.of(session.account),
        )


class EventResponse(BaseModel):
    event_id: EventIdField
    name: str = Field(description="Name shown to buyers", examples=["Summer Festival"])
    starts_at: UtcDatetime = Field(description="When the event starts", examples=[_TIME])

    @classmethod
    def of(cls, event: TicketedEvent) -> Self:
        return cls(event_id=event.id, name=event.name, starts_at=event.starts_at)


class SeatResponse(BaseModel):
    seat_id: SeatIdField
    label: str = Field(description="Row and number", examples=["A-01"])
    price_cents: int = Field(description="Price in cents", examples=[5000])
    status: SeatStatus = Field(
        description="`AVAILABLE`, `HELD` while someone pays, or `SOLD`", examples=["AVAILABLE"]
    )
    version: int = Field(
        description="Grows with every change. Ignore a seat older than the one you have",
        examples=[0],
    )

    @classmethod
    def of(cls, view: SeatView) -> Self:
        return cls(
            seat_id=view.seat_id,
            label=view.label,
            price_cents=view.price_cents,
            status=view.status,
            version=view.version,
        )


class BookingRequest(BaseModel):
    event_id: EventIdField
    seat_id: SeatIdField


class OrderResponse(BaseModel):
    order_id: UUID = Field(description="Order", examples=[_ORDER_ID])
    event_id: EventIdField
    seat_id: SeatIdField
    status: OrderStatus = Field(
        description=(
            "`QUEUED`: waiting its turn. "
            "`PENDING_PAYMENT`: seat held until `expires_at`. "
            "`PAYMENT_PROCESSING`: charging. "
            "`PAYMENT_REVIEW`: the result of the charge is unknown, the seat stays held. "
            "Final: `CONFIRMED`, `REJECTED`, `PAYMENT_FAILED`, `EXPIRED`"
        ),
        examples=["PENDING_PAYMENT"],
    )
    reason: str | None = Field(
        description="Why the order was rejected, failed or is under review",
        examples=["SEAT_UNAVAILABLE"],
    )
    expires_at: UtcDatetime | None = Field(
        description="Deadline to request the payment", examples=[_TIME]
    )
    updated_at: UtcDatetime = Field(description="Time of the last change", examples=[_TIME])
    version: int = Field(description="Grows with every change of status", examples=[1])
    queue_position: int | None = Field(
        default=None,
        description="Approximate place in the queue, starting at 1. Only while `QUEUED`",
        examples=[42],
    )

    @classmethod
    def of(cls, view: OrderView, queue_position: int | None = None) -> Self:
        return cls(
            order_id=view.order_id,
            event_id=view.event_id,
            seat_id=view.seat_id,
            status=view.status,
            reason=view.reason,
            expires_at=view.expires_at,
            updated_at=view.updated_at,
            version=view.version,
            queue_position=queue_position,
        )


class OrderSummaryResponse(BaseModel):
    order: OrderResponse = Field(
        description="The order", examples=[{"order_id": _ORDER_ID, "status": "CONFIRMED"}]
    )
    event_name: str = Field(description="Name of the event", examples=["Summer Festival"])
    event_starts_at: UtcDatetime = Field(description="When the event starts", examples=[_TIME])
    seat_label: str = Field(description="Row and number of the seat", examples=["A-01"])
    amount_cents: int = Field(description="Price of the order in cents", examples=[5000])
    idempotency_key: str = Field(
        description="Key sent with the booking", examples=["b7d2f0c8-purchase-1"]
    )
    created_at: UtcDatetime = Field(description="When it was booked", examples=[_TIME])

    @classmethod
    def of(cls, summary: OrderSummary) -> Self:
        return cls(
            order=OrderResponse.of(summary.order),
            event_name=summary.event_name,
            event_starts_at=summary.event_starts_at,
            seat_label=summary.seat_label,
            amount_cents=summary.amount_cents,
            idempotency_key=summary.idempotency_key,
            created_at=summary.created_at,
        )


class PaymentReviewResponse(BaseModel):
    order: OrderResponse = Field(
        description="The order. `reason` holds the last error and `updated_at` when it got here",
        examples=[{"order_id": _ORDER_ID, "status": "PAYMENT_REVIEW"}],
    )
    user_id: UUID = Field(description="Buyer", examples=[_USER_ID])
    payment_id: UUID = Field(
        description="Idempotency key of the charge. Search for it in the payment gateway",
        examples=[_PAYMENT_ID],
    )
    amount_cents: int = Field(description="Amount of the charge in cents", examples=[5000])
    event_name: str = Field(description="Name of the event", examples=["Summer Festival"])
    seat_label: str = Field(description="Row and number of the seat", examples=["A-01"])

    @classmethod
    def of(cls, summary: OrderSummary) -> Self:
        return cls(
            order=OrderResponse.of(summary.order),
            user_id=summary.order.user_id,
            payment_id=derive_payment_id(summary.order.order_id),
            amount_cents=summary.amount_cents,
            event_name=summary.event_name,
            seat_label=summary.seat_label,
        )


class ConfirmReviewRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    gateway_ref: str = Field(
        min_length=1,
        max_length=200,
        description="Reference of the charge in the payment gateway",
        examples=["ch_3PqX7c2eZvKYlo2C"],
    )


class PaymentRequest(BaseModel):
    scenario: PaymentScenario | None = Field(
        default=None,
        description=(
            "Result to simulate. Only in demo mode. "
            "`APPROVED` and `DECLINED` answer at once. "
            "`TIMEOUT` and `UNAVAILABLE` use up the retries, for about 40 seconds, and leave the "
            "order in `PAYMENT_REVIEW` until an operator replays the message"
        ),
        examples=["DECLINED"],
    )


class CreateEventRequest(BaseModel):
    name: str = Field(
        min_length=1, max_length=200, description="Name for buyers", examples=["Summer Festival"]
    )
    starts_at: AwareDatetime = Field(
        description="When the event starts, with its time zone", examples=[_TIME]
    )
    rows: int = Field(ge=1, le=26, description="Rows, named from A to Z", examples=[5])
    seats_per_row: int = Field(ge=1, le=99, description="Seats in each row", examples=[10])
    price_cents: int = Field(
        ge=0, le=100_000_000, description="Price of every seat, in cents", examples=[5000]
    )


class DeadLetterResponse(BaseModel):
    id: UUID = Field(description="Failed message", examples=[_DEAD_LETTER_ID])
    status: DeadLetterStatus = Field(description="What was done with it", examples=["PENDING"])
    created_at: UtcDatetime = Field(description="When it was stored", examples=[_TIME])
    message_id: UUID | None = Field(
        description="Id of the original message, if it could be read", examples=[_ORDER_ID]
    )
    topic: str = Field(
        description="Topic where it failed first", examples=["ticket.payment.requested"]
    )
    partition: int = Field(description="Partition where it failed first", examples=[2])
    offset: int = Field(description="Offset where it failed first", examples=[41])
    retry_count: int = Field(description="Retries before giving up", examples=[2])
    error_type: str = Field(description="Type of the last error", examples=["GatewayTimeoutError"])
    error_message: str | None = Field(
        description="Text of the last error", examples=["simulated timeout"]
    )
    payload: str = Field(
        description="Message as text. Unreadable bytes are replaced", examples=['{"type": "..."}']
    )

    @classmethod
    def of(cls, letter: DeadLetter) -> Self:
        return cls(
            id=letter.id,
            status=letter.status,
            created_at=letter.created_at,
            message_id=letter.message_id,
            topic=letter.original_topic,
            partition=letter.original_partition,
            offset=letter.original_offset,
            retry_count=letter.retry_count,
            error_type=letter.error_type,
            error_message=letter.error_message,
            payload=(letter.payload or b"").decode(errors="replace"),
        )


class HealthResponse(BaseModel):
    status: Literal["ok"] = Field(description="Always `ok`", examples=["ok"])


class ReadinessResponse(BaseModel):
    ready: bool = Field(description="Whether every service answers", examples=[True])
    services: dict[str, bool] = Field(
        description="Result for each service",
        examples=[{"postgres": True, "redis": True, "kafka": True}],
    )


class ErrorDetail(BaseModel):
    field: str = Field(description="Part of the request with the problem", examples=["body.rows"])
    message: str = Field(description="What is wrong", examples=["Field required"])


class ErrorResponse(BaseModel):
    code: str = Field(description="Stable code for programs", examples=["seat_unavailable"])
    message: str = Field(description="Explanation for people", examples=["seat A-01 is taken"])
    details: list[ErrorDetail] = Field(
        default=[],
        description="One entry per invalid field. Only for `invalid_request`",
        examples=[[]],
    )
