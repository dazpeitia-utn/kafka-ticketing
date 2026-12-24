# Deployment

> The system has not been deployed to the cloud yet. What was tested is the image, the
> `all-workers` process with one CPU, and Kafka with SASL_SSL, all of them locally.

You need three managed services and two processes of your own.

```mermaid
flowchart LR
    web["Web app"] --> api["API"]
    api --> kafka[["Managed Kafka"]]
    api --> db[("Managed PostgreSQL")]
    api --> redis[("Managed Redis")]
    kafka --> workers["All workers"]
    workers --> kafka
    workers --> db
    workers --> redis
```

## 1. Create the services

| Service | Examples | What to check |
| --- | --- | --- |
| PostgreSQL 16 | Neon, Supabase | Use the direct connection, not the pooled one. Include `?sslmode=require` |
| Kafka | Confluent Cloud, Aiven | SASL_SSL, 33 partitions and compacted topics |
| Redis 7 | Upstash, Redis Cloud | Publish and subscribe, and at least 100 connections |

Create them in the same region as your processes. Each purchase makes several trips to the database.

## 2. Set the variables

Both processes use the same values. Save them as secrets in your platform, never in the repository.

| Variable | Value |
| --- | --- |
| `DATABASE_URL` | URL of PostgreSQL |
| `DATABASE_POOL_SIZE` | `3` is enough for `all-workers`, which opens up to 12 connections with it. The default is `10` |
| `REDIS_URL` | URL of Redis. With TLS, it starts with `rediss://` |
| `KAFKA_BOOTSTRAP_SERVERS` | Address of the cluster |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` |
| `KAFKA_SASL_MECHANISM` | The one your provider asks for |
| `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` | Kafka credentials |
| `KAFKA_REPLICATION_FACTOR` | `3` |

Only the API needs these:

| Variable | Value |
| --- | --- |
| `API_TOKEN_SECRET` | A long random text. `openssl rand -hex 32` creates one. Every copy of the API needs the same |
| `FORWARDED_ALLOW_IPS` | Address of the proxy in front of the API. See below |
| `API_HOST` | `0.0.0.0` |
| `API_CORS_ORIGINS` | Address of the web app, such as `https://tickets.example.com` |
| `API_DEMO_MODE` | `true` only for a public demo with the simulated gateway |

Without `FORWARDED_ALLOW_IPS`, all the users behind a proxy share its address, and so the limit of
`API_AUTH_RATE_LIMIT`. Use `*` only if nobody can reach the API without the proxy, and the proxy replaces
the `X-Forwarded-For` header that clients send.

The API listens on `PORT` if the platform sets it, and on 8000 otherwise.

The Kafka certificate must come from a public authority. There is no setting yet for a private one.

## 3. Prepare the database and the topics

Run these once, and again before each new version. Repeating them is safe.

```bash
docker build -f docker/Dockerfile -t ticketing .
```

```bash
docker run --rm --env-file production.env ticketing alembic upgrade head
```

```bash
docker run --rm --env-file production.env ticketing ticketing create-topics
```

Create your operator account. It asks for a password:

```bash
docker run --rm -it --env-file production.env ticketing ticketing save-user you@example.com --role OPERATOR
```

`production.env` holds the variables above. Keep it out of the repository.

## 4. Start the processes

Build both from [docker/Dockerfile](../docker/Dockerfile), with a different command:

| Process | Command | Type |
| --- | --- | --- |
| API | `ticketing api` | Web service, with `/ready` as health check |
| Workers | `ticketing all-workers` | Background service, always on |

- **Do not let the workers sleep.** Without them, bookings stay in the queue and holds never expire.
- **Restart on failure.** If one worker fails, the whole process ends so that the platform starts it
  again.
- **Give them 40 seconds to stop**, so the work in progress can finish.
- **Live streams** stay open while a buyer waits. If the platform limits the length of a request, the
  client connects again.

## 5. Check it

```bash
curl https://your-api.example.com/ready
```

It must answer `{"ready":true,...}` with every service in `true`. Then log in as the operator, create an
event with `POST /v1/admin/events` and buy a seat in `/docs`.

## Growing

Replace `all-workers` with one service per worker, and give more replicas to the busy ones:

| Process | Replicas |
| --- | --- |
| API | As many as you need |
| `reservation-worker`, `payment-worker`, `projector` | Up to 6, one per partition |
| `retry-worker`, `dlq-worker` | Up to 3, one per partition |
| `outbox-relay` | Two for safety. Only one works at a time |
| `expiration-worker` | Any number. They share the work |

`ticketing_consumer_lag` tells you which worker falls behind.

## Before selling real tickets

- Verify the email of new accounts, and add a way to recover a password.
- Turn off `API_DEMO_MODE`, which lets anyone enter as a guest.
- Serve the API only over HTTPS. Tokens and passwords travel in the requests.
- `/metrics` and `/docs` are public. Restrict them at the proxy if that matters to you.
- The payment gateway is simulated. A real one needs a new adapter for the `PaymentGateway` port.
