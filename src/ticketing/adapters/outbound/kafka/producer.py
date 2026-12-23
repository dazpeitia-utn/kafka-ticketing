import asyncio
from threading import Event, Thread
from typing import Protocol

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from ticketing.adapters import metrics
from ticketing.adapters.message_codec import SCHEMA_VERSION, encode, to_bytes
from ticketing.application.errors import MessagePublishError
from ticketing.domain.events import Message as DomainMessage

type Headers = dict[str, str]


class ProducerBrokenError(Exception):
    """The producer hit a fatal error and cannot recover. The process must restart."""


class MessageSender(Protocol):
    async def send(
        self, topic: str, key: bytes | None, value: bytes | None, headers: Headers
    ) -> None:
        """Return once the broker acknowledges. Raise ``MessagePublishError`` otherwise."""
        ...


class KafkaProducer:
    """Idempotent producer with an ``await``-able send.

    The client reports deliveries from ``poll``, which blocks, so a thread runs it and hands
    each result back to the event loop.
    """

    def __init__(self, client_config: dict[str, str], delivery_timeout_ms: int = 30_000) -> None:
        self._producer = Producer(
            {
                **client_config,
                "enable.idempotence": True,
                "acks": "all",
                # Retry until the delivery timeout, in order and without duplicates.
                "retries": 2_147_483_647,
                "max.in.flight.requests.per.connection": 5,
                "delivery.timeout.ms": delivery_timeout_ms,
                "linger.ms": 5,
                "compression.type": "lz4",
                # Same key-to-partition mapping as the Java clients.
                "partitioner": "murmur2_random",
            }
        )
        self._closing = Event()
        self._poller = Thread(target=self._poll, name="kafka-producer", daemon=True)
        self._poller.start()

    async def send(
        self, topic: str, key: bytes | None, value: bytes | None, headers: Headers
    ) -> None:
        loop = asyncio.get_running_loop()
        delivered: asyncio.Future[None] = loop.create_future()

        def settle(error: KafkaError | None) -> None:
            if delivered.done():  # The caller was cancelled.
                return
            result = "ok" if error is None else "error"
            metrics.PRODUCED.labels(topic, result).inc()
            if error is None:
                delivered.set_result(None)
            else:
                delivered.set_exception(_to_exception(error))

        def on_delivery(error: KafkaError | None, _: Message) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(settle, error)

        try:
            self._producer.produce(
                topic,
                key=key,
                value=value,
                headers=[(name, text.encode()) for name, text in headers.items()],
                on_delivery=on_delivery,
            )
        except BufferError as error:
            raise MessagePublishError("the local producer queue is full") from error
        except KafkaException as error:
            raise _to_exception(error.args[0]) from error
        await delivered

    async def check(self) -> None:
        """Raise ``MessagePublishError`` if the cluster does not answer."""
        try:
            await asyncio.to_thread(self._producer.list_topics, timeout=2)
        except KafkaException as error:
            raise _to_exception(error.args[0]) from error

    async def close(self) -> None:
        """Wait for pending messages, then stop. Safe to call twice."""
        await asyncio.to_thread(self._producer.flush)
        self._closing.set()
        await asyncio.to_thread(self._poller.join)

    def _poll(self) -> None:
        while not self._closing.is_set():
            self._producer.poll(0.1)


class KafkaEventPublisher:
    """Publishes a message straight to the broker, without the outbox."""

    def __init__(self, sender: MessageSender) -> None:
        self._sender = sender

    async def publish(self, message: DomainMessage) -> None:
        encoded = encode(message)
        await self._sender.send(
            encoded.topic,
            encoded.key.encode(),
            to_bytes(encoded.payload),
            message_headers(str(message.message_id), encoded.type),
        )


def message_headers(message_id: str, message_type: str) -> Headers:
    """Headers let consumers route and deduplicate without parsing the payload."""
    return {
        "message_id": message_id,
        "message_type": message_type,
        "schema_version": str(SCHEMA_VERSION),
    }


def _to_exception(error: KafkaError) -> Exception:
    if error.fatal():
        return ProducerBrokenError(error.str())
    return MessagePublishError(error.str())
