# Architecture - Tomato Live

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
