"""Errors the workers use to choose between retrying and dead-lettering.

``DomainError`` is not listed here, but it also counts as permanent.
"""

from ticketing.domain.entities import RejectionReason


class ApplicationError(Exception):
    """Base class for application errors."""


class TransientError(ApplicationError):
    """It may work later: send the message to a retry topic."""


class PermanentError(ApplicationError):
    """It will never work: send the message to the DLQ."""


class OrderNotFoundError(PermanentError):
    pass


class SeatNotFoundError(PermanentError):
    pass


class EventNotFoundError(PermanentError):
    pass


class DeadLetterNotFoundError(PermanentError):
    pass


class DeadLetterAlreadyHandledError(PermanentError):
    """The message was already replayed or discarded."""


class ActiveOrderExistsError(ApplicationError):
    """The user or the seat already has an active order. The use case rejects the booking."""

    def __init__(self, reason: RejectionReason) -> None:
        super().__init__(reason)
        self.reason = reason


class SeatUnavailableError(ApplicationError):
    """The seat is taken, or another request for it is in progress."""


class RateLimitedError(ApplicationError):
    """The user sent too many requests."""

    def __init__(self, retry_after_seconds: int) -> None:
        super().__init__(f"too many requests, try again in {retry_after_seconds} s")
        self.retry_after_seconds = retry_after_seconds


class GatewayReferenceUsedError(ApplicationError):
    """Another payment already has this gateway reference."""


class EmailTakenError(ApplicationError):
    """Another account already uses this email."""


class InvalidCredentialsError(ApplicationError):
    """The email or the password is wrong."""


class InvalidTokenError(ApplicationError):
    """The request has no valid session."""


class ForbiddenError(ApplicationError):
    """The role of the user does not allow this."""


class DemoModeDisabledError(ApplicationError):
    """The request uses a feature that only exists in demos."""


class IdempotencyKeyReusedError(ApplicationError):
    """The client reused an idempotency key for a different seat."""


class OrderAlreadyExistsError(ApplicationError):
    """The same purchase attempt was already stored, so there is nothing left to do."""


class StorageUnavailableError(TransientError):
    """PostgreSQL or Redis is unreachable, or the transaction was aborted.

    Workers wait and try again in place. During an outage every message would fail, so retry
    topics would only push all of them to the DLQ.
    """


class ConcurrentUpdateError(TransientError):
    """Another transaction changed the row after it was loaded."""


class MessagePublishError(TransientError):
    """The broker did not acknowledge the message."""


class GatewayUnavailableError(TransientError):
    """The gateway answered with an error and did not charge."""


class GatewayTimeoutError(TransientError):
    """The gateway did not answer, so the user may have been charged."""
