"""Business rule violations. Retrying one of these never helps."""


class DomainError(Exception):
    """Base class for every business rule violation."""


class InvalidValueError(DomainError, ValueError):
    """A value object was built from invalid data."""


class InvalidStateTransitionError(DomainError):
    def __init__(self, machine: str, current: str, target: str) -> None:
        super().__init__(f"{machine}: cannot go from {current} to {target}")
        self.machine = machine
        self.current = current
        self.target = target


class ReservationExpiredError(DomainError):
    """The hold ran out before the payment started."""


class ReservationNotExpiredError(DomainError):
    """Someone tried to expire a hold that is still valid."""
