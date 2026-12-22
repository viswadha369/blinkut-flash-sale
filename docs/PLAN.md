# Build Plan

## Stack

- TypeScript on Node.js 22, npm workspaces monorepo
- Fastify for HTTP, pino for structured logs, prom-client for metrics
- PostgreSQL 16: inventory, orders, outbox tables, idempotency keys
- Redis 7: catalog cache, rate limiter, waiting room, sold-out flags
- Redpanda (Kafka API) as the event backbone, accessed with kafkajs
- Prometheus, Loki, Grafana for metrics, logs, dashboard
- k6 for load tests
- Docker Compose on one VPS behind Caddy (HTTPS); Helm chart as a bonus

### Why Redpanda

- Kafka semantics: partition by `store_id:product_id` key gives per-product ordering.
- Retained log: consumers can replay from offset 0 to rebuild the catalog read model.
- Consumer groups with committed offsets survive a killed consumer (chaos test).
- Single binary, no ZooKeeper, runs in about 1 GB of RAM.

## Repo layout

```
services/
  gateway/        public edge: auth, rate limit, waiting room, proxy
  inventory/      reserve/confirm/release, TTL sweeper, outbox relay
  checkout/       orders, saga, idempotency, payment webhook
  catalog/        read-model consumer and GET products
  payment-mock/   fake provider, delayed signed webhooks
  notification/   order-event consumer
  ops-copilot/    MCP server + /api/ops/ask
packages/
  common/         logger, correlation ID, metrics, kafka, outbox relay, event types
contracts/
  openapi.yaml    every HTTP endpoint
  events/         JSON Schema per event
infra/
  docker-compose.yml, Caddyfile, prometheus, loki, grafana dashboards
  helm/           bonus chart
loadtest/         k6 scripts and saved results
scripts/          replay, DLQ replay, chaos test
```

## Key designs

### Zero oversell (M2)

One Postgres transaction per reserve:

```sql
UPDATE inventory
   SET available = available - $qty, reserved = reserved + $qty, version = version + 1
 WHERE store_id = $1 AND product_id = $2 AND available >= $qty
RETURNING available, version;
-- 0 rows => 409 SOLD_OUT
INSERT INTO reservations (...) VALUES (..., expires_at = now() + ttl);
INSERT INTO outbox (aggregate_key, type, payload) VALUES (...);
```

- The conditional `UPDATE` takes a row lock, so concurrent reserves on the same row serialize and `available` never goes below zero. A `CHECK (available >= 0)` constraint backs it up.
- Redis sold-out flag short-circuits 409s once stock hits zero, so the DB is not hammered after sell-out.
- Confirm moves `reserved` to `sold`. Release (payment failed, timeout, TTL) moves `reserved` back to `available`. Each transition is guarded by reservation status (`HELD -> CONFIRMED | RELEASED`) so it runs once.
- TTL sweeper: `SELECT ... WHERE status='HELD' AND expires_at < now() FOR UPDATE SKIP LOCKED`, release in batches.
- Invariant checked by tests and the load test: `available + reserved + sold = initial_stock`, and `sold <= initial_stock`.

### Checkout saga (M3)

Orchestrated by the checkout service. Order states:

`PENDING_PAYMENT -> CONFIRMED` or `PENDING_PAYMENT -> FAILED | EXPIRED` (compensated by releasing the reservation).

1. `POST /api/checkout` with `Idempotency-Key`: store key + request hash; same key returns the stored response; same key with a different body returns 422.
2. Create order and payment intent at payment-mock (idempotent on order ID).
3. payment-mock sends a signed webhook after a random delay; about 20% fail; some arrive duplicated or out of order.
4. Webhook handler verifies `X-Signature` (HMAC-SHA256, 5-minute tolerance, constant-time compare), dedupes on `event_id`, applies the transition with a status guard, writes outbox event in the same transaction.
5. Inventory consumes `order.confirmed` / `order.failed` and confirms or releases the reservation.
6. Timeout job: orders still `PENDING_PAYMENT` after the deadline become `EXPIRED` and release stock. A late success webhook on an expired order is recorded and triggers a refund event, never a double confirm.

### Outbox and consumers (M4)

- Business row and outbox row written in one transaction; no direct publish from request handlers.
- Relay polls `outbox` with `FOR UPDATE SKIP LOCKED`, publishes with key `store_id:product_id` (or `order_id`), marks published. At-least-once.
- Every consumer has a `processed_events(consumer, event_id)` table; insert-on-conflict-skip inside the handler transaction makes it idempotent.
- Catalog read model applies an event only if `event.version > stored.version`, which also guards ordering.
- Replay: `scripts/replay-catalog.ts` truncates the read model and resets the consumer group to offset 0.
- DLQ (G2): after N retries a message goes to `<topic>.dlq`; `scripts/dlq-replay.ts` lists and republishes.

### Spike protection (M5)

- Token-bucket rate limit per user and per IP in Redis (Lua script); returns 429 with `Retry-After`.
- Waiting room for flash products: Redis sorted set queue; admits N users per second; reserve without an admission token returns 429 with `Retry-After` and a queue position.
- Backpressure: bounded in-flight concurrency in inventory; when the DB pool queue is full, shed load with 429 instead of timing out.
- Catalog serves from Redis, falls back to its own read-model table; never calls inventory synchronously, so it stays up when inventory is slow. Cache entries are invalidated by the stock-changed consumer.

### Observability (M7)

- `x-correlation-id` created at the gateway, passed through HTTP headers and Kafka message headers, included in every log line.
- RED metrics per route and per consumer: rate, errors, duration histograms.
- Grafana dashboard provisioned from JSON in the repo.
- ops-copilot exposes MCP tools (`query_metrics`, `search_logs`, `top_errors`, `timeline`) over Prometheus and Loki APIs, plus `POST /api/ops/ask` that runs the same tools and summarizes with an LLM. A rule-based fallback works without an API key.

## Required contract (kept exactly)

| Method | Path | Notes |
|---|---|---|
| POST | /api/eval/setup | Enabled only when `EVAL_HOOKS_ENABLED=true`; seeds stock, returns `{"users":[{"id","token"}]}` |
| GET | /api/stores/:storeId/products | From catalog read model |
| POST | /api/cart/reserve | `{"store_id","product_id","qty"}` returns `{"reservation_id"}`; 409 sold out; 429 + Retry-After |
| POST | /api/checkout | `{"reservation_id"}` + `Idempotency-Key`; returns order `id` and `status` |
| POST | /api/payments/webhook | `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`; secret `whsec_aiopen_r2_test` |
| GET | /api/orders/:id | `status` becomes `CONFIRMED` once paid |

## Schedule (5 days)

| Day | Deliverables |
|---|---|
| 1 | Repo, monorepo skeleton, Docker Compose (Postgres, Redis, Redpanda), common package, gateway + inventory reserve/release/TTL, eval setup hook, concurrency test proving zero oversell |
| 2 | Checkout saga, idempotency keys, payment-mock with delayed signed failing webhooks, webhook verification, timeouts and compensation, unit and integration tests |
| 3 | Outbox relay, Redpanda topics, catalog read model + cache invalidation, notification worker, idempotent consumers, replay script, DLQ + replay tool |
| 4 | Rate limit, waiting room, backpressure; Prometheus, Loki, Grafana dashboard; deploy to VPS with HTTPS; k6 load test on the live link with results committed |
| 5 | ops-copilot MCP server + ask endpoint, chaos test, bonus (nearest store with stock, restock suggestions, Helm chart), OpenAPI + event schema docs, README, ARCHITECTURE, walkthrough prep |

## Walkthrough prep

- Consistency model: strong and serialized per (store, product) row in Postgres; eventual (sub-second target) for the catalog read model.
- Hardest race: concurrent reserve on one row, and a late payment-success webhook racing the timeout release.
- Broker choice: see "Why Redpanda".
- What breaks first at 10x: the single hot inventory row in Postgres. Next step is sharding stock into N sub-buckets per product or moving the hot counter into Redis with a Lua decrement and asynchronous durable write.

## Open decisions

- Hosting: single VPS with Docker Compose (recommended) vs Railway or Render.
- LLM provider for ops-copilot.
