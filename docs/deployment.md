# Deployment

> The system has not been deployed to the cloud yet. What was tested, all of it locally: the one-server
> setup, with a purchase over HTTPS, a restart and a restored backup, and Kafka with SASL_SSL.

There are two ways to run it:

| | One server | Managed services |
| --- | --- | --- |
| What you need | A virtual server and a domain | Three services and a platform for two processes |
| Cost | Fixed | Depends on the plans and the traffic |
| If a machine fails | Everything stops until you fix it | The providers handle it |
| Good for | A demo or a small sale | Growing, or a sale that cannot stop |

The web app is separate in both cases. Any host of static sites works, such as Cloudflare.

## One server

`docker-compose.prod.yml` runs everything. Only Caddy can be reached from outside. It gets the HTTPS
certificate, renews it, and passes the requests to the API.

```mermaid
flowchart LR
    web["Web app"] -- "HTTPS" --> caddy["Caddy"]
    subgraph server["Server"]
        caddy --> api["API"]
        api --> kafka[["Kafka"]]
        api --> db[("PostgreSQL")]
        api --> redis[("Redis")]
        kafka --> workers["All workers"]
        workers --> db
        workers --> redis
        db --> backup["Daily backup"]
    end
```

### What you need

- A server with Linux, 2 GB of memory and 20 GB of disk. The system uses about 700 MB when idle, and
  building the image needs some more.
- [Docker](https://docs.docker.com/engine/install/) with Compose on that server.
- A domain or subdomain for the API, such as `api.example.com`, with an `A` record that points to the
  server. If your DNS is in Cloudflare, choose "DNS only". Otherwise every buyer seems to come from the
  same address, and they share the limit of logins.
- Ports 80 and 443 open in the firewall of your provider, and 22 for you. Use an SSH key, not a password.

### Install it

On the server:

```bash
git clone https://github.com/dazpeitia-utn/kafka-ticketing.git
```

```bash
cd kafka-ticketing && cp .env.production.example .env.production && chmod 600 .env.production
```

Fill in `.env.production`. The file explains each value, and nothing starts if a required one is
missing. Choose `POSTGRES_PASSWORD` before the first start, because changing it later in the file does not
change it in the database. Then start everything:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml up --build -d
```

Create your operator account. It asks for a password:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml run --rm api ticketing save-user you@example.com --role OPERATOR
```

Open `https://api.example.com/ready`. Every service must be `true`. Then log in as the operator in
`/docs`, and create an event with `POST /v1/admin/events`.

### Look after it

To see what is running, or the log of a service:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml ps
```

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml logs --tail 100 workers
```

To install a new version, make a backup first. The API stops for a few seconds:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml restart backup
```

```bash
git pull && docker compose --env-file .env.production -f docker-compose.prod.yml up --build -d
```

Never add `--volumes` to `down`. It deletes the database.

### Backups

The `backup` service saves the database in `backups/` when it starts and then every day. It keeps them for
`BACKUP_DAYS`, 7 by default. **They are on the same server, so copy them somewhere else too.** They hold
the emails and password hashes of your users.

To go back to a copy, losing everything that happened after it:

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml stop api workers
```

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml exec -T postgres pg_restore -U ticketing -d ticketing --clean --if-exists --single-transaction --exit-on-error < backups/FILE.dump
```

```bash
docker compose --env-file .env.production -f docker-compose.prod.yml up -d
```

Redis still remembers the lost orders for a while. To forget them too, restart `redis` and then
`workers`.

## Managed services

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

### 1. Create the services

| Service | Examples | What to check |
| --- | --- | --- |
| PostgreSQL 16 | Neon, Supabase | Use the direct connection, not the pooled one. Include `?sslmode=require` |
| Kafka | Confluent Cloud, Aiven | SASL_SSL, 33 partitions and compacted topics |
| Redis 7 | Upstash, Redis Cloud | Publish and subscribe, and at least 100 connections |

Create them in the same region as your processes. Each purchase makes several trips to the database.

### 2. Set the variables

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

### 3. Prepare the database and the topics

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

### 4. Start the processes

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

### 5. Check it

```bash
curl https://your-api.example.com/ready
```

It must answer `{"ready":true,...}` with every service in `true`. Then log in as the operator, create an
event with `POST /v1/admin/events` and buy a seat in `/docs`.

### Growing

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
- `/docs` is public, and so is `/metrics` on managed services. Restrict them at the proxy if that matters
  to you.
- The payment gateway is simulated. A real one needs a new adapter for the `PaymentGateway` port.
