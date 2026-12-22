# Blinkut Flash Sale

Zero-oversell inventory and checkout for a festival flash sale: 500 dark stores, 20 hot products, 50,000 units dropped at 8 PM.

Status: work in progress. See [docs/PLAN.md](docs/PLAN.md) for the build plan and [ARCHITECTURE.md](ARCHITECTURE.md) for the design.

## Services

| Service | Responsibility |
|---|---|
| gateway | Public API, JWT auth, rate limiting, waiting room, correlation IDs |
| inventory | Source of truth per store and product, reservations with TTL, outbox |
| checkout | Orders, saga across inventory and payment, idempotency keys, webhook |
| catalog | CQRS read model built from inventory events, Redis cache |
| payment-mock | Mock provider that sends delayed, signed, sometimes failing webhooks |
| notification | Worker that consumes order events and sends notifications |
| ops-copilot | MCP server and HTTP endpoint that answers ops questions from logs and metrics |

## Run locally

To be filled in once the Docker Compose stack lands.
