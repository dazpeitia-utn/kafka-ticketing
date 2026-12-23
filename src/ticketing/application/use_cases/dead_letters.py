from collections.abc import Sequence
from uuid import UUID

from ticketing.application.errors import (
    DeadLetterAlreadyHandledError,
    DeadLetterNotFoundError,
)
from ticketing.application.models import DeadLetter, DeadLetterStatus
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.messaging import DeadLetterReplayer
from ticketing.application.ports.persistence import UnitOfWork, UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events
from ticketing.domain.commands import RequestPayment
from ticketing.domain.events import Message
from ticketing.domain.state_machine import OrderStatus


class HandleDeadLetter:
    """Store a failed message. If it was a payment in progress, send the order to review."""

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock) -> None:
        self._new_uow = new_uow
        self._clock = clock

    async def __call__(self, dead_letter: DeadLetter, message: Message | None) -> None:
        """``message`` is ``None`` when the payload cannot be read."""
        async with self._new_uow() as uow:
            await uow.dead_letters.add(dead_letter)
            if isinstance(message, RequestPayment):
                await self._send_to_review(uow, message, dead_letter.error_type)
            await uow.commit()

    async def _send_to_review(self, uow: UnitOfWork, message: RequestPayment, reason: str) -> None:
        order = await uow.orders.get_for_update(message.order_id)
        if order is None or order.status is not OrderStatus.PAYMENT_PROCESSING:
            return
        payment = await uow.payments.get_by_order(order.id)
        if payment is not None:
            payment.mark_unknown()
            await uow.payments.save(payment)
        order.send_to_review(reason, self._clock.now())
        await uow.orders.save(order)
        await store_events(uow, order)


class ListDeadLetters:
    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(
        self, status: DeadLetterStatus = DeadLetterStatus.PENDING, limit: int = 50
    ) -> Sequence[DeadLetter]:
        async with self._new_uow() as uow:
            return await uow.dead_letters.list_by_status(status, limit)


class ReplayDeadLetter:
    """Send a failed message back to its original topic.

    A crash before the commit can replay it twice. Consumers already tolerate duplicates.
    """

    def __init__(self, new_uow: UnitOfWorkFactory, replayer: DeadLetterReplayer) -> None:
        self._new_uow = new_uow
        self._replayer = replayer

    async def __call__(self, dead_letter_id: UUID) -> None:
        async with self._new_uow() as uow:
            dead_letter = await _get_pending(uow, dead_letter_id)
            await self._replayer.replay(dead_letter)
            await uow.dead_letters.set_status(dead_letter_id, DeadLetterStatus.REPLAYED)
            await uow.commit()


class DiscardDeadLetter:
    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, dead_letter_id: UUID) -> None:
        async with self._new_uow() as uow:
            await _get_pending(uow, dead_letter_id)
            await uow.dead_letters.set_status(dead_letter_id, DeadLetterStatus.DISCARDED)
            await uow.commit()


async def _get_pending(uow: UnitOfWork, dead_letter_id: UUID) -> DeadLetter:
    dead_letter = await uow.dead_letters.get_for_update(dead_letter_id)
    if dead_letter is None:
        raise DeadLetterNotFoundError(f"dead letter {dead_letter_id} not found")
    if dead_letter.status is not DeadLetterStatus.PENDING:
        raise DeadLetterAlreadyHandledError(f"dead letter {dead_letter_id} is {dead_letter.status}")
    return dead_letter
