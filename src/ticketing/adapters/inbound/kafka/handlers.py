from collections.abc import Awaitable, Callable

from ticketing.adapters.inbound.kafka.worker import Record, RecordHandler
from ticketing.adapters.message_codec import MalformedMessageError, decode
from ticketing.domain.events import Message


def handle_with[M: Message](
    message_type: type[M], use_case: Callable[[M], Awaitable[None]]
) -> RecordHandler:
    """Decode each record and pass it to the use case."""

    async def handle(record: Record) -> None:
        message = decode(record.value)
        if not isinstance(message, message_type):
            raise MalformedMessageError(
                f"expected {message_type.__name__}, got {type(message).__name__}"
            )
        await use_case(message)

    return handle
