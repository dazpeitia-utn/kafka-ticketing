"""Identifiers and small immutable values."""

import re
from dataclasses import dataclass
from datetime import datetime
from typing import NewType
from uuid import UUID, uuid5

from ticketing.domain.exceptions import InvalidValueError

UserId = NewType("UserId", UUID)
EventId = NewType("EventId", UUID)
SeatId = NewType("SeatId", UUID)
OrderId = NewType("OrderId", UUID)
PaymentId = NewType("PaymentId", UUID)

# Changing these would change every derived id, which breaks deduplication.
_ORDER_NAMESPACE = UUID("6f0f3a52-5c0e-4a57-9d0b-0f6f1f1c7a11")
_PAYMENT_NAMESPACE = UUID("b1f5c8de-27a4-4c39-8a43-93d1a7b6e422")

MIN_PASSWORD_LENGTH = 10
MAX_PASSWORD_LENGTH = 128
_EMAIL = re.compile(r"[^@\s\x00-\x1f]+@[^@\s\x00-\x1f]+\.[^@\s\x00-\x1f]+")


@dataclass(frozen=True, slots=True)
class IdempotencyKey:
    """Key chosen by the client to identify one purchase attempt."""

    MAX_LENGTH = 128

    value: str

    def __post_init__(self) -> None:
        if not self.value.strip():
            raise InvalidValueError("idempotency key cannot be blank")
        if len(self.value) > self.MAX_LENGTH:
            raise InvalidValueError(f"idempotency key is longer than {self.MAX_LENGTH} characters")

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True)
class Email:
    """Address of an account, in lower case so each one has a single account."""

    MAX_LENGTH = 254

    value: str

    def __post_init__(self) -> None:
        normalized = self.value.strip().lower()
        if len(normalized) > self.MAX_LENGTH or not _EMAIL.fullmatch(normalized):
            raise InvalidValueError("the email is not valid")
        object.__setattr__(self, "value", normalized)

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True, slots=True, order=True)
class Money:
    """Amount in cents. The system works with a single currency."""

    cents: int

    def __post_init__(self) -> None:
        if self.cents < 0:
            raise InvalidValueError("amount cannot be negative")


def check_password(password: str) -> None:
    """Length matters more than symbols. The upper limit bounds the work of hashing it."""
    if not MIN_PASSWORD_LENGTH <= len(password) <= MAX_PASSWORD_LENGTH:
        raise InvalidValueError(
            f"the password needs {MIN_PASSWORD_LENGTH} to {MAX_PASSWORD_LENGTH} characters"
        )


def derive_order_id(user_id: UserId, key: IdempotencyKey) -> OrderId:
    """Same user and key always give the same order, so client retries are harmless."""
    return OrderId(uuid5(_ORDER_NAMESPACE, f"{user_id}:{key}"))


def derive_payment_id(order_id: OrderId) -> PaymentId:
    """One payment per order. The gateway uses this id as its idempotency key."""
    return PaymentId(uuid5(_PAYMENT_NAMESPACE, str(order_id)))


def require_aware(moment: datetime) -> datetime:
    """Reject datetimes without a timezone."""
    if moment.utcoffset() is None:
        raise InvalidValueError("datetime must include a timezone")
    return moment
