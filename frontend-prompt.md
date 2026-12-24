# Build the web app for Kafka Ticketing

Act as a senior frontend architect and React engineer. Build a production-grade, portfolio-ready web
app, in its own repository, for an existing ticket booking backend similar to Ticketmaster. The
backend sells each seat exactly once while many users compete for it, and the app must make that
visible and easy to understand.

Do not write any code yet. Start with step 1 of "How to work", at the end.

## 1. The backend

Python 3.12, FastAPI, Apache Kafka, PostgreSQL and Redis, with a hexagonal architecture.

How a purchase works:

1. The API accepts a booking, puts it in a Kafka topic and answers `202` with an order in `QUEUED`.
   The seat is not reserved yet.
2. A reservation worker holds the seat in PostgreSQL for 120 seconds, or rejects the order.
3. The user requests the payment. From then on the order cannot expire.
4. A payment worker charges through a simulated gateway. Temporary failures are retried after 5 and
   30 seconds. If they persist, the message goes to a dead letter queue (DLQ) and the order to
   `PAYMENT_REVIEW`, with the seat still held because the user may have been charged.
5. Every change is copied to Redis, which feeds the order queries, the live stream and the seat map.

Run it locally from the backend repository:

```bash
docker compose up --build -d
docker compose exec api ticketing create-event "Summer Festival"
```

- API: `http://localhost:8000`, with Swagger at `/docs` and the schema at `/openapi.json`
- CORS already allows `http://localhost:5173` and `http://localhost:3000`
- Local operator account: `operator@example.com`, with password `local-operator`

The live `/openapi.json` is the source of truth. If it contradicts this document, follow the schema
and tell me.

### Endpoints that exist today

| Endpoint | Needs | Result |
| --- | --- | --- |
| `POST /v1/auth/signup` | body `{email, password}` | `201` session. The password needs 10 to 128 characters |
| `POST /v1/auth/login` | body `{email, password}` | `200` session |
| `POST /v1/auth/guest` | demo mode, no body | `201` session of a new buyer without an account |
| `GET /v1/auth/me` | token | `200` `{user_id, email, role}` |
| `GET /v1/events?limit=` | nothing | `200` array of `{event_id, name, starts_at}`. Limit 1 to 100, default 20 |
| `GET /v1/events/{event_id}` | nothing | `200` event |
| `GET /v1/events/{event_id}/seats` | nothing | `200` array of `{seat_id, label, price_cents, status, version}` |
| `POST /v1/bookings` | token, `Idempotency-Key`, body `{event_id, seat_id}` | `202` order |
| `GET /v1/orders?limit=` | token | `200` array of the user's orders, newest first. Limit 1 to 100, default 50 |
| `GET /v1/orders/{order_id}` | token | `200` order |
| `GET /v1/orders/{order_id}/stream` | token | Server-sent events |
| `POST /v1/orders/{order_id}/payment` | token, optional body `{scenario}` | `202` order |
| `POST /v1/admin/events` | token of `ORGANIZER` or `OPERATOR`, body `{name, starts_at, rows, seats_per_row, price_cents}` | `201` event |
| `GET /v1/admin/dead-letters?status=&limit=` | token of `OPERATOR` | `200` array of failed messages |
| `GET /v1/admin/payment-reviews?limit=` | token of `OPERATOR` | `200` array of payments in review |
| `POST /v1/admin/payment-reviews/{order_id}/confirm` | token of `OPERATOR`, body `{gateway_ref}` | `200` order, now `CONFIRMED` |
| `POST /v1/admin/payment-reviews/{order_id}/cancel` | token of `OPERATOR`, no body | `200` order, now `PAYMENT_FAILED` |
| `POST /v1/admin/dead-letters/{dead_letter_id}/replay` | token of `OPERATOR` | `204` |
| `POST /v1/admin/dead-letters/{dead_letter_id}/discard` | token of `OPERATOR` | `204` |
| `GET /health` | nothing | `200 {status}` |
| `GET /ready` | nothing | `200` or `503`, `{ready, services: {postgres, redis, kafka}}` |
| `GET /metrics` | nothing | Prometheus text, for the API process only |

- **Session:** `{access_token, token_type, expires_at, user: {user_id, email, role}}`. Send the token as
  `Authorization: Bearer <access_token>`. It lasts one hour and cannot be renewed: on
  `401 unauthorized`, ask the user to log in again. To log out, forget it. `role` is `BUYER`, `ORGANIZER`
  or `OPERATOR`, and signing up always creates a `BUYER`. `email` is `null` for guests.
- **Order:** `{order_id, event_id, seat_id, status, reason, expires_at, updated_at, version,
  queue_position}`. `queue_position` only has a value while the order is `QUEUED`, and never in the
  stream.
- **Order in a list:** `{order, event_name, event_starts_at, seat_label, amount_cents,
  idempotency_key, created_at}`, where `order` has the fields above. A `QUEUED` order is not listed
  yet, so remember its id until it appears.
- **Payment `scenario`:** only for demos. `APPROVED` and `DECLINED` answer at once. `TIMEOUT` and
  `UNAVAILABLE` use up the retries, for about 40 seconds, then the order moves to `PAYMENT_REVIEW` and
  a failed message appears in the DLQ. Once an operator replays it, the order becomes `CONFIRMED`.
  The backend must have `API_DEMO_MODE=true`, which is the default in Docker Compose.
- **Creating an event:** 1 to 26 rows, 1 to 99 seats per row, one price for every seat, and
  `starts_at` with a time zone. Labels look like `A-01`.
- **Failed message:** `{id, status, created_at, message_id, topic, partition, offset, retry_count,
  error_type, error_message, payload}`. Its status is `PENDING`, `REPLAYED` or `DISCARDED`. `payload`
  is text and may not be valid JSON.
- **Payment in review:** `{order, user_id, payment_id, amount_cents, event_name, seat_label}`. An order
  in `PAYMENT_REVIEW` never ends by itself, and discarding its failed message does not release the
  seat. The operator has three options: replay the message, which moves the order back to
  `PAYMENT_PROCESSING`; confirm the order, if the charge exists in the gateway; or cancel it, if there
  was no charge or it was refunded. The last two cannot be undone, so ask for confirmation. They answer
  `409 invalid_state` if the order is not in review.
- Prices are integers in cents. The backend has no currency, so make it a setting of the app.

### Order statuses

These are the only ones. Do not invent others, such as `HOLDING`, `PAID`, `RETRYING` or `DLQ`.

| Status | Final | What the user should understand |
| --- | --- | --- |
| `QUEUED` | No | Waiting for a turn. Show `queue_position` |
| `REJECTED` | Yes | No seat. `reason` is `SEAT_UNAVAILABLE` or `ACTIVE_ORDER_EXISTS` |
| `PENDING_PAYMENT` | No | The seat is held until `expires_at`. Show a countdown and the pay button |
| `PAYMENT_PROCESSING` | No | Charging. It includes automatic retries, so it can take about a minute |
| `PAYMENT_REVIEW` | No | The result of the charge is unknown. The seat stays held. Do not offer to pay again |
| `CONFIRMED` | Yes | Ticket bought |
| `PAYMENT_FAILED` | Yes | Payment declined. The seat was released |
| `EXPIRED` | Yes | The user did not pay in time. The seat was released |

`reason` can also have a value after a failed or uncertain payment. Treat values you do not know as
plain text. Seats are `AVAILABLE`, `HELD` or `SOLD`.

### Errors

Every error has the body `{code, message, details: [{field, message}]}`. Decide by `code`, never by
`message`.

| Status | `code` |
| --- | --- |
| 401 | `unauthorized`, `invalid_credentials` |
| 403 | `forbidden`, or `demo_mode_disabled`: hide the payment scenarios and the guest button |
| 404 | `event_not_found`, `seat_not_found`, `order_not_found`, `dead_letter_not_found` |
| 409 | `email_taken`, `seat_unavailable`, `idempotency_key_reused`, `invalid_state`, `gateway_ref_used`, `reservation_expired`, `dead_letter_already_handled` |
| 422 | `invalid_request`, with the invalid fields in `details` |
| 429 | `rate_limited`, with the seconds to wait in the `Retry-After` header |
| 503 | `service_unavailable`. Repeat the request with the same idempotency key |

### Rules that shape the UI

- One seat per order, and one active order per user and event. A confirmed order still counts as
  active, so each user can buy one seat per event.
- **Idempotency key:** create it once per purchase attempt, save it before sending, and reuse it for
  every retry of that attempt. The backend returns the same order. Use a new key after `REJECTED`,
  `EXPIRED` or `PAYMENT_FAILED`, or for another seat.
- Losing a seat usually shows up as an immediate `409 seat_unavailable`, not as a `REJECTED` order.
  It can also mean that another request for the seat is in progress, so refresh the seat map.
- Paying twice returns `409 invalid_state`. Get the order again instead of showing an error.
- Each user can send 20 bookings every 10 seconds, by default. Repeated requests count.
- **Live stream:** the browser `EventSource` cannot send the token, so read the stream with `fetch`.
  Each message has `id` (the order version), `event: order` and the order as JSON in `data`. Lines
  that start with `:` keep the connection open. The first message is the current status, and the
  stream closes at a final one. If it closes earlier, reconnect with increasing waits, then fall
  back to polling `GET /v1/orders/{order_id}`.
- The stream has no queue position. While the order is `QUEUED`, also poll the order every 2 seconds.
- Ignore any order or seat with a lower `version` than the one on screen.
- There is no live stream for seats. Poll the seat map every 2 or 3 seconds while it is visible.
- Local browsers use HTTP/1.1, with about 6 connections per host, and each stream takes one. Open one
  stream at most per tab, and close it with an `AbortController` when leaving the page.

### What does not exist yet

| Id | Missing | What to do for now |
| --- | --- | --- |
| G1 | Renewing a session, email verification and password recovery | Ask to log in again when the token expires |
| G2 | Editing, publishing or pausing events, sections, several prices, sales totals | Only create events. Calculate occupancy from the seat map |
| G3 | Consumer lag, outbox delay and worker health as JSON | Show `/ready` and link to Prometheus and Kafka UI, with configurable addresses |
| G4 | History of an order or search by idempotency key | Show the changes that this browser received |

Never present simulated data as real. If a screen needs something from this table, leave it out or
mark it as "coming soon". For each one worth adding, propose the exact contract: method, path,
request, response, errors and who can use it. I will take the proposals to the backend.

The backend has a Locust stress test, continuous integration and a deployment guide. It is not
deployed yet, so there is no public address.

## 2. The product

The role of the session decides the experience, with route guards. The backend enforces it too:

**Buyer**
- Event list, with search by name. Load seats to show availability only for visible events.
- Interactive seat map with price, legend and changes made by other users.
- Checkout that follows the order live: queue position, payment countdown and a clear result for
  every status. Reloading the page must resume the same order.
- A payment scenario selector, only when an environment variable turns on the demo mode of the app.
- My tickets, with each order's status, order id and idempotency key.

**Organizer**
- Create an event with a preview of its seats.
- Occupancy and expected revenue of each event, calculated from its seat map.

**Operator**
- Health of PostgreSQL, Redis and Kafka.
- Failed messages: filter by status, see topic, partition, offset, retries, error and payload.
- Payments in review, with the actions to confirm or cancel each order.
- Replay and discard, with a confirmation that explains the effect.

**Concurrency Lab**, enabled with an environment variable. It uses the real API:
- Many users, one seat: exactly one wins. Use one guest session per user. By default, an address can
  create 30 per minute.
- One user, one key, many repeated requests: they all return the same order. Stay under the limit of
  20 per 10 seconds.
- One user, two seats: the second order ends in `REJECTED` with `ACTIVE_ORDER_EXISTS`.
- Payment outage: pay with `TIMEOUT`, watch the order reach `PAYMENT_REVIEW`, then replay its message
  from the operator console and watch it become `CONFIRMED`.
- Show the responses grouped by result, and check at the end that no seat was sold twice. Poll the
  orders instead of opening one stream each. The browser sends about 6 requests at a time, so say
  that this is a demonstration and not a load test. Limit it to 100 requests.

The admin key must never be in the code, the bundle or a `VITE_` variable. The organizer or operator
types it, and it stays in memory or `sessionStorage`. Note that both use the same key today.

## 3. Technology

- React 19, strict TypeScript and Vite, as a static single-page app
- Tailwind CSS and shadcn/ui
- TanStack Query for server data. Zustand only for temporary UI state
- React Hook Form and Zod
- Types and client generated from `/openapi.json`, with a saved copy of the schema and a command to
  update it
- Feature-Sliced Design (`app`, `pages`, `widgets`, `features`, `entities`, `shared`), with its import
  rules checked by the linter. Do not create layers or slices that stay empty
- MSW for tests and offline development, with handlers that follow the schema

## 4. Quality

- The server decides. A seat only looks reserved after the backend says so.
- Disable the buttons while a request is in flight, and handle loading, empty, error and
  disconnected states.
- At zero, the countdown asks the backend for the order instead of assuming that it expired.
- WCAG 2.2 AA: keyboard use of the seat map, seat status not shown by color alone, and status changes
  announced to screen readers. It must work well on phones.
- UI text in Spanish (Argentina), kept in one place. Code, comments and docs in English.
- Vitest and Testing Library for: seat conflict, reuse of the idempotency key, stream reconnection
  and fallback, old versions ignored, route guards and message replay.
- Playwright against the real backend for a complete purchase and for two buyers competing for one
  seat.
- GitHub Actions with lint, types, tests and build.
- `README.md`, `CHANGELOG.md` (Keep a Changelog and SemVer), `docs/architecture.md` with Mermaid
  diagrams, and a `CLAUDE.md` that requires updating them with every meaningful change.
- `.env.example`, a multi-stage `Dockerfile`, and settings for one static host.

## 5. How to work

1. **Propose, without code.** Read `/openapi.json` first, or ask me for it if you cannot reach it.
   Then give me: the folder tree, the routes with their roles, the main screens and their states, how
   the order stream and its fallback work, the contracts you propose for section "What does not exist
   yet", and any decision that you need from me. Wait for my approval.
2. **Build in slices**, and wait for my approval after each one:
   1. App shell, API client, order stream, login and test setup
   2. Buyer
   3. Concurrency Lab
   4. Organizer
   5. Operator
   6. Playwright tests, CI, deployment files and final docs

At the end of each slice, run every check, show me how to try it, and tell me what does not work or
was not tested.
