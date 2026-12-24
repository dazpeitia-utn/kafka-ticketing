from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Request

from ticketing.application.ports.admission import RateLimiter
from ticketing.application.use_cases.accounts import (
    GetAccount,
    LogIn,
    RequireRole,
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
from ticketing.application.use_cases.queries import (
    GetEvent,
    GetOrder,
    GetSeatMap,
    ListEvents,
    ListOrders,
    WatchOrder,
)
from ticketing.application.use_cases.request_payment import RequestOrderPayment
from ticketing.application.use_cases.submit_booking import SubmitBooking


@dataclass(frozen=True, slots=True, kw_only=True)
class ApiServices:
    """Everything the endpoints need. Tests build it with other adapters."""

    sessions: Sessions
    sign_up: SignUp
    log_in: LogIn
    start_guest_session: StartGuestSession
    get_account: GetAccount
    require_role: RequireRole
    # Limits how often one address can use the public account endpoints.
    address_limiter: RateLimiter
    submit_booking: SubmitBooking
    get_order: GetOrder
    list_orders: ListOrders
    watch_order: WatchOrder
    request_payment: RequestOrderPayment
    list_events: ListEvents
    get_event: GetEvent
    get_seat_map: GetSeatMap
    create_event: CreateEvent
    list_payment_reviews: ListPaymentReviews
    confirm_reviewed_order: ConfirmReviewedOrder
    cancel_reviewed_order: CancelReviewedOrder
    list_dead_letters: ListDeadLetters
    replay_dead_letter: ReplayDeadLetter
    discard_dead_letter: DiscardDeadLetter
    # Each one raises if its service does not answer.
    readiness_checks: dict[str, Callable[[], Awaitable[None]]]


def _get_services(request: Request) -> ApiServices:
    services: ApiServices = request.app.state.services
    return services


Services = Annotated[ApiServices, Depends(_get_services)]
