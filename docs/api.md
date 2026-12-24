# API

The complete reference is generated from the code, so it is always up to date. Start the API and
open:

| Path | Content |
| --- | --- |
| `/docs` | Swagger UI, to read and try the endpoints |
| `/redoc` | ReDoc, a reference page that is easier to read |
| `/openapi.json` | The schema itself, to generate clients |

## Endpoints

| Endpoint | What it does |
| --- | --- |
| `POST /v1/auth/signup` | Creates a buyer account and logs in |
| `POST /v1/auth/login` | Returns a token |
| `POST /v1/auth/guest` | Returns the token of a new guest, in demo mode |
| `GET /v1/auth/me` | Returns the account of the token |
| `GET /v1/events` | Lists the events on sale |
| `GET /v1/events/{event_id}` | Returns one event |
| `GET /v1/events/{event_id}/seats` | Returns the seat map |
| `POST /v1/bookings` | Puts a booking in the queue |
| `GET /v1/orders` | Lists the orders of the user, with their event and seat |
| `GET /v1/orders/{order_id}` | Returns an order and its place in the queue |
| `GET /v1/orders/{order_id}/stream` | Sends every change of an order, live |
| `POST /v1/orders/{order_id}/payment` | Requests the payment of an order |
| `POST /v1/admin/events` | Creates an event and its seats |
| `GET /v1/admin/payment-reviews` | Lists the orders whose charge has an unknown result |
| `POST /v1/admin/payment-reviews/{order_id}/confirm` | Sells the seat, because the charge exists |
| `POST /v1/admin/payment-reviews/{order_id}/cancel` | Releases the seat, because there was no charge |
| `GET /v1/admin/dead-letters` | Lists failed messages |
| `POST /v1/admin/dead-letters/{dead_letter_id}/replay` | Sends a failed message back to its topic |
| `POST /v1/admin/dead-letters/{dead_letter_id}/discard` | Marks a failed message as not worth replaying |
| `GET /health` | Tells whether the process runs |
| `GET /ready` | Tells whether PostgreSQL, Redis and Kafka answer |
| `GET /metrics` | Returns the metrics for Prometheus |

## Sessions and roles

Events and seats are public. Everything else about a purchase needs a token:

```js
const response = await fetch(`${api}/v1/auth/login`, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ email, password }),
});
const { access_token, expires_at, user } = await response.json();
```

Send it in every request, as `Authorization: Bearer <access_token>`. It lasts one hour by default. After
that the answer is `401 unauthorized`, and the user logs in again. To log out, forget the token.

| Role | Can do |
| --- | --- |
| `BUYER` | Book, pay and see their own orders |
| `ORGANIZER` | The same, and create events |
| `OPERATOR` | The same, and handle failed messages and payments in review |

- **Signing up always creates a buyer.** The other roles come from the command line:
  `ticketing save-user EMAIL --role OPERATOR`. It also replaces the password, because whoever signed up
  with that email may not own it.
- **Guests** exist so that visitors of a demo can buy without an account. They need `API_DEMO_MODE`, and
  lose access to their orders when the token expires.
- **Changing a role or password** ends the access to `/v1/admin` at once. For bookings and orders, a
  token already issued works until it expires.
- **Limits:** ten attempts to log in per account and address every 15 minutes, besides
  `API_AUTH_RATE_LIMIT`.

There is no email verification, password recovery or way to renew a token yet.

## Headers

| Header | Used in | Meaning |
| --- | --- | --- |
| `Authorization` | Bookings, orders, `/v1/auth/me` and `/v1/admin` | `Bearer` and the token |
| `Idempotency-Key` | `POST /v1/bookings` | Text chosen by the client for each purchase |

Send the same `Idempotency-Key` again after a timeout or a lost connection. The answer is the same
order, and nobody books or pays twice. Redis remembers the key for a day. After that, or if Redis
loses its data, a repeated request can answer `409 seat_unavailable` while your own order holds the
seat. `GET /v1/orders/{order_id}` still returns that order.

## Following an order

`POST /v1/bookings` answers `202` as soon as the booking is in the queue. The result comes later, in
the order. There are two ways to follow it:

- Ask for `GET /v1/orders/{order_id}` every second or two. It includes `queue_position`.
- Read `GET /v1/orders/{order_id}/stream`. It sends the order at once and after every change, and ends
  when the status is final.

```text
id: 1
event: order
data: {"order_id": "e3a1b7c4-92d5-5f60-a8e2-4c6b1d9f7053", "status": "PENDING_PAYMENT", ...}
```

The browser `EventSource` cannot send the token, so read the stream with `fetch`:

```js
const response = await fetch(`${api}/v1/orders/${orderId}/stream`, {
  headers: { Authorization: `Bearer ${accessToken}` },
});
const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
let buffer = "";
while (true) {
  const { value, done } = await reader.read();
  if (done) break;
  buffer += value;
  const blocks = buffer.split("\n\n");
  buffer = blocks.pop();
  for (const block of blocks) {
    const data = block.split("\n").find((line) => line.startsWith("data: "));
    if (data) show(JSON.parse(data.slice(6)));
  }
}
```

If the stream ends before a final status, connect again. Lines that start with `:` only keep the
connection open.

A queued order is not in `GET /v1/orders` yet. It appears once the seat is held or the booking is
rejected.

## Simulating payments

With `API_DEMO_MODE=true`, the body of `POST /v1/orders/{order_id}/payment` can choose the result:

```json
{ "scenario": "TIMEOUT" }
```

| Scenario | What happens |
| --- | --- |
| `APPROVED` | The order ends in `CONFIRMED` |
| `DECLINED` | The order ends in `PAYMENT_FAILED` and the seat is released |
| `TIMEOUT` | The retries fail for about 40 seconds. The order moves to `PAYMENT_REVIEW` and the message to the DLQ |
| `UNAVAILABLE` | The same, but the gateway answers with an error |

The simulated outage ends there: once an operator replays the message, the payment is processed
normally. Without a body, the result depends on the `PAYMENT_` settings.

## Resolving payments in review

An order in `PAYMENT_REVIEW` keeps its seat until an operator acts. Discarding its failed message is
not enough.

1. **Replay the message.** This is the safest option, because the gateway charges each payment once.
   The order goes back to `PAYMENT_PROCESSING`.
2. **Confirm** the order if the gateway has a charge with that `payment_id`. Send its reference in
   `gateway_ref`.
3. **Cancel** the order if there is no charge, or after refunding it. It ends in `PAYMENT_FAILED`, with
   the reason `CANCELLED_BY_OPERATOR`.

Confirming and cancelling cannot be undone. Afterwards, replaying the message has no effect, so you can
discard it.

## Errors

Every error has the same body. Programs should use `code`, because `message` can change.

```json
{ "code": "seat_unavailable", "message": "seat A-01 is taken", "details": [] }
```

| Status | `code` | What to do |
| --- | --- | --- |
| 401 | `unauthorized` | Log in again. The token is missing, wrong or expired |
| 401 | `invalid_credentials` | Check the email and password |
| 403 | `forbidden` | Use an account with another role |
| 403 | `demo_mode_disabled` | Pay without `scenario`, or log in instead of entering as a guest |
| 409 | `email_taken` | Log in, or use another email |
| 404 | `event_not_found`, `seat_not_found`, `order_not_found`, `dead_letter_not_found` | Check the id. Orders of other users are not found either |
| 409 | `seat_unavailable` | Choose another seat |
| 409 | `idempotency_key_reused` | Use a new key for a different seat |
| 409 | `invalid_state` | Get the order again. It may be paid already |
| 409 | `gateway_ref_used` | Check the reference. Another payment has it |
| 409 | `reservation_expired` | Book again with a new key |
| 409 | `dead_letter_already_handled` | Nothing |
| 422 | `invalid_request` | Fix the fields listed in `details` |
| 429 | `rate_limited` | Wait the seconds in `Retry-After` |
| 503 | `service_unavailable` | Repeat the request with the same key |

## Checklist for every endpoint

- `tags` and a short `summary`
- A docstring that says what it does and when to use it
- A `response_model` and an explicit success status code
- A user from `CurrentUser`, `Organizer` or `Operator`, unless the endpoint is public
- Every error it can return, through `error_responses(...)`
- `Field(description=..., examples=[...])` on every request and response field

`tests/unit/api/test_openapi.py` checks this list on every endpoint and field, and fails if a new endpoint is
public by mistake. New errors of the core
are mapped to a status in `src/ticketing/adapters/inbound/api/errors.py`.
