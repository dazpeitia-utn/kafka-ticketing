"""Errors the workers use to choose between retrying and dead-lettering.

``DomainError`` is not listed here, but it also counts as permanent.
"""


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


class DeadLetterNotFoundError(PermanentError):
    pass


class ActiveOrderExistsError(ApplicationError):
    """The user or the seat already has an active order. The use case rejects the booking."""


class IdempotencyKeyReusedError(ApplicationError):
    """The client reused an idempotency key for a different seat."""


class OrderAlreadyExistsError(ApplicationError):
    """The same purchase attempt was already stored, so there is nothing left to do."""


class StorageUnavailableError(TransientError):
    """The database is unreachable or aborted the transaction."""


class ConcurrentUpdateError(TransientError):
    """Another transaction changed the row after it was loaded."""


class MessagePublishError(TransientError):
    """The broker did not acknowledge the message."""


class GatewayUnavailableError(TransientError):
    """The gateway answered with an error and did not charge."""


class GatewayTimeoutError(TransientError):
    """The gateway did not answer, so the user may have been charged."""
