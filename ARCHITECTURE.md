# Tomato Live architecture

```mermaid
flowchart TD
    Client[Customer, rider or restaurant] --> API[FastAPI]
    Provider[Mock payment provider] --> API
    API --> DB[(PostgreSQL)]
    API --> Cache[(Redis GEO and heartbeats)]
    DB --> Worker[Four dispatch workers]
    Worker --> Cache
    Worker --> DB
    API --> Model[Gemini tool selection]
    API --> Events[Redis Pub/Sub]
    Events --> SSE[Authorized SSE snapshots and updates]
    SSE --> Client
```

## Data and consistency

Actors store role, capacity and active load. Orders store ownership, state, payment, coordinates, surge and batch. Dispatch offers link a rider and an order with expiry. A dispatch job has one primary key per order and a due time. Order receipts use actor and key as a composite identity. Webhook events have unique provider IDs.

New tables are created on startup. The old idempotency_keys table remains untouched. Avoid replaying pre-upgrade requests across the cutover because new receipts begin empty. Drain the old worker before switching. Do not run mixed versions against the same services. The maintenance loop recovers unassigned READY orders. No prior Redis queue is consumed.

- Concurrent creations compete for one receipt using INSERT ON CONFLICT. Rollback releases the claim. A changed payload conflicts.
- The payment signature covers the timestamp, a dot and the exact raw bytes. A five-minute window, unique event ID, amount check and locked PLACED order guard the transition to ACCEPTED.
- READY and the scheduled job commit together. Four consumers select due jobs with FOR UPDATE OF orders SKIP LOCKED. Another worker can service a different order. Failure rolls back job changes. Workers capture a process-local event before checking the queue. READY and late accept paths wake them after commit. Workers wait until the next due job or a five-minute safety check. Recovery runs on startup and roughly every five minutes. Each API process runs its own workers. A crash between commit and notification may delay work until recovery.
- The worker searches Redis GEO in distance order and filters heartbeats older than 60 seconds. It counts reservations and locks the rider before issuing an offer. The job remains due at expiry. A late acceptance can also reschedule it. Recently expired riders cool down for 30 seconds. Retries search up to 50 km and prefer fewer prior offers among eligible riders. GEO distance breaks ties.
- Acceptance locks order, offer and rider in that order. The transaction checks freshness, capacity, ownership, payment and status, expires siblings and increments load. Customers can cancel through ACCEPTED. Restaurants and admins can cancel through READY. Cancellation invalidates pending offers. Completion and cancellation release capacity. Peer locks use SKIP LOCKED, so a contested pair can miss batching.
- The signed-in actor must own the resource or have explicit admin access. A rider cannot update another rider's location. The test hook deliberately returns three non-admin roles.

## Delivery estimates and bonuses

One atomic Redis Lua script compares timestamps and writes GEO position, heartbeat and 60-second metadata. An older concurrent ping cannot overwrite a newer stored position. After an empty active-order lookup, a Redis idle hint skips SQL for up to 15 seconds. Acceptance overwrites the hint after commit. A concurrent empty lookup uses SET NX so it cannot overwrite a fresh assignment. A failed overwrite can delay push events until expiry. The periodic SSE snapshot reads authoritative state. Lua removes stale heartbeats and GEO members together. SSE subscribes before its current snapshot and sends fresh snapshots every 12 seconds. Reconnection recovers current state, without replaying all missed events.

A two-order batch requires both orders READY, pickups within 1.5 km, drops within 2 km and additional travel of at most 1.5 km per order. The route visits pickups and then drops in creation order. Independent assignments may share a rider without forming a batch. ETA sums remaining route legs using great-circle distance, road factor 1.35 and assumed speed 25 km/h. Actual traffic and restaurant waiting time are unknown.

Near-term jobs in a local coordinate box approximate demand. Remaining slots within 10 km approximate supply. Demand above supply expands the initial radius to 12.5 km, above twice supply to 15 km. Surge changes the radius while keeping candidates in nearest-first order within an attempt round. Search can expand to 50 km after waiting. Customer totals remain unchanged.

Sliding windows use a verified actor and operation group, with separate anonymous, seed and payment IP buckets. Locations allow 60 per rider per minute, seed 30 per IP, payments 1200 per IP. Redis failure logs an error and allows requests through. Redis remains necessary for dispatch and tracking.

## Support

Gemini chooses get_order_snapshot or get_dispatch_and_eta. Neither accepts a model-provided order ID. Server-side facts determine the text, so provider prose cannot introduce a new order state. Delay labels use payment, expired offers, location freshness and time since the last order update. That timestamp is a proxy for stage duration. The fallback uses the same facts and reports tool_used as fallback.

## Data model and trade-offs

```mermaid
erDiagram
    ACTORS ||--o{ ORDERS : customer
    ACTORS ||--o{ ORDERS : restaurant
    ACTORS o|--o{ ORDERS : rider
    ORDERS ||--o| DISPATCH_JOBS : schedules
    ORDERS ||--o{ DISPATCH_OFFERS : receives
    ACTORS ||--o{ DISPATCH_OFFERS : considers
```

Receipt responses preserve idempotency independently of later changes. Webhook IDs guard replay. Orders sharing a batch ID travel together. The delay report pages open orders and uses a single heartbeat lookup per page. It uses the same stage heuristics as support. A missing heartbeat indicates stale tracking. It does not establish a rider's physical location.

Database locks enforce correctness even when in-process notifications are missed. The recovery interval reduces idle SQL at the cost of slower recovery after a missed signal. Redis location writes are fast, but active order reads still scale with ping rate. The /health route bypasses both stores. The /readyz probe checks SQL and Redis within eight seconds and returns 503 on failure. Confirm database readiness with an authenticated order read.
