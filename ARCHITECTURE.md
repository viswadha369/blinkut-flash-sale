# Architecture

Work in progress. This document will cover:

- Service boundaries and the data each service owns
- Consistency model (strong on inventory, eventual on the catalog read model)
- Reservation lifecycle: reserve, confirm, release, TTL expiry
- Checkout saga states and compensation paths
- Outbox relay, topics, partition keys, and every event schema
- Spike protection: rate limits, waiting room, backpressure, cache invalidation
- Observability: structured logs, correlation IDs, RED metrics, dashboard, ops copilot
- Failure modes and what breaks first at 10x
