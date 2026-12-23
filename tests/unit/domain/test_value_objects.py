from datetime import datetime
from uuid import UUID, uuid4

import pytest

from ticketing.domain.exceptions import InvalidValueError
from ticketing.domain.value_objects import (
    IdempotencyKey,
    Money,
    OrderId,
    UserId,
    derive_order_id,
    derive_payment_id,
    require_aware,
)


@pytest.mark.parametrize("value", ["", "   ", "x" * 129])
def test_invalid_idempotency_keys_are_rejected(value: str) -> None:
    with pytest.raises(InvalidValueError):
        IdempotencyKey(value)


def test_idempotency_key_accepts_the_maximum_length() -> None:
    assert str(IdempotencyKey("x" * 128)) == "x" * 128


def test_money_cannot_be_negative() -> None:
    assert Money(0).cents == 0
    with pytest.raises(InvalidValueError):
        Money(-1)


def test_order_id_depends_on_user_and_key() -> None:
    user, other_user = UserId(uuid4()), UserId(uuid4())
    key = IdempotencyKey("same")

    assert derive_order_id(user, key) == derive_order_id(user, IdempotencyKey("same"))
    assert derive_order_id(user, key) != derive_order_id(other_user, key)
    assert derive_order_id(user, key) != derive_order_id(user, IdempotencyKey("other"))


def test_derived_ids_never_change_between_releases() -> None:
    order_id = derive_order_id(UserId(UUID(int=1)), IdempotencyKey("key"))

    assert order_id == OrderId(UUID("cd92266c-66c4-5489-942a-8439ac4737bf"))
    assert derive_payment_id(order_id) == UUID("8e2e4242-89ff-5889-abc8-b5eb49743303")


def test_naive_datetimes_are_rejected() -> None:
    with pytest.raises(InvalidValueError):
        require_aware(datetime(2026, 1, 1))  # noqa: DTZ001
