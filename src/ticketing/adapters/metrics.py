"""Prometheus metrics. Every process exposes the ones it uses."""

from prometheus_client import Counter, Gauge, Histogram

PRODUCED = Counter("ticketing_messages_produced", "Messages sent to Kafka", ["topic", "result"])
CONSUMED = Counter(
    "ticketing_messages_consumed", "Records handled by a consumer", ["group", "topic", "outcome"]
)
PROCESSING_SECONDS = Histogram(
    "ticketing_message_processing_seconds", "Time to handle one record", ["group", "topic"]
)
FORWARDED = Counter(
    "ticketing_messages_forwarded",
    "Failed records moved to a retry topic or the DLQ",
    ["origin", "destination"],
)
CONSUMER_LAG = Gauge(
    "ticketing_consumer_lag", "Records waiting to be handled", ["group", "topic", "partition"]
)
OUTBOX_DELAY_SECONDS = Gauge(
    "ticketing_outbox_delay_seconds", "Age of the oldest message waiting in the outbox"
)
HTTP_REQUESTS = Counter("ticketing_http_requests", "HTTP requests", ["method", "route", "status"])
HTTP_SECONDS = Histogram(
    "ticketing_http_request_seconds", "Time until the response starts", ["method", "route"]
)
