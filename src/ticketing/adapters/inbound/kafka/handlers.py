from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from ticketing.adapters.inbound.kafka.worker import Record, RecordHandler
from ticketing.adapters.message_codec import MalformedMessageError, decode
from ticketing.domain.events import Message


def handle_with(
    use_cases: Mapping[type[Message], Callable[[Any], Awaitable[None]]],
) -> RecordHandler:
    """Decode each record and pass it to the use case for its type."""

    async def handle(record: Record) -> None:
        message = decode(record.value)
        use_case = use_cases.get(type(message))
        if use_case is None:
            raise MalformedMessageError(f"{type(message).__name__} does not belong in this topic")
        await use_case(message)

    return handle
