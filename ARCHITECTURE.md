# Architecture - Tomato Live

## System Diagram

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider] --> API[FastAPI Backend on Render]
    API --> PG[(Neon PostgreSQL - Orders, Actors, Offers, Locks)]
    API --> RD[(Upstash Redis - GEO Locations, Pub/Sub, Rate Limit)]
    API --> AI[Gemini API - Grounded Tool-Calling Support]
    W[Payment Webhook Provider] -->|HMAC-SHA256| API
    BG[Async Dispatch Worker] <--> PG
    BG <--> RD
```

## Data Model
- actors: id, role, name, lat, lng, capacity, active_orders
- orders: id, customer_id, restaurant_id, rider_id, status, payment_status, total, surge_multiplier, batch_id
- dispatch_offers: id, order_id, rider_id, status, expires_at
- idempotency_keys: key (PK), actor_id, response_status, response_body
- webhook_events: event_id (PK), event_type, processed_at

## Key Design Decisions
1. Preventing Double Assignment: accept_dispatch_offer acquires PostgreSQL row-level SELECT FOR UPDATE locks on dispatch_offers, orders, and actors inside one transaction.
2. Late Acceptance After Timeout: Offers carry expires_at = created_at + 30s. Late accepts return 410 Gone; the worker sweeps expired offers every 5s and re-queues the order.
3. Scaling Location Writes: 5-second GPS pings write only to Redis (GEOADD, ZADD, HSET in a pipeline), avoiding Postgres write amplification.

## Trade-offs
1. **Redis-only GPS Pings vs. Postgres History:** Storing 5-second rider pings exclusively in Redis (`GEOADD` + `ZADD` + `HSET`) prevents PostgreSQL write amplification and keeps nearest-rider queries sub-millisecond, at the trade-off of not persisting full historical GPS breadcrumb trails in SQL.
2. **Pessimistic Row Locking (`SELECT FOR UPDATE`) vs. Optimistic Locking:** Row-level locks inside a single transaction guarantee zero double-assignments and strict rider capacity enforcement under heavy contention, trading a small amount of lock wait time for strong correctness.
3. **SSE + Redis Pub/Sub vs. WebSockets:** Server-Sent Events are lightweight, work cleanly over standard HTTP/proxies (like Render/Cloudflare), and automatically reconnect, though they are unidirectional (server-to-client) rather than full-duplex.
