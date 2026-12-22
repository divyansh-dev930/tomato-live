# Tomato Live - Order Dispatch & Live Tracking Backend

High-concurrency food delivery dispatch, live SSE tracking, HMAC-verified payment webhooks, and grounded Gemini AI support built with FastAPI, PostgreSQL (Neon), and Redis (Upstash).

## Quick Start (Local)
    python -m venv venv
    venv\Scripts\activate
    pip install -r requirements.txt
    cp .env.example .env
    uvicorn app.main:app --reload

Open Swagger docs at http://localhost:8000/docs

## Feature Status
- M1 Auth & RBAC: JWT (customer, restaurant, rider, admin), Pydantic validation, unified error schema.
- M2 State Machine & Idempotency: Strict transition map + Idempotency-Key response caching.
- M3 Rider Locations: Redis GEOADD/GEOSEARCH + 60s heartbeat offline pruning.
- M4 Async Dispatch: Redis queue worker, 30s offer timeout + re-dispatch, PostgreSQL SELECT FOR UPDATE locks.
- M5 Live Tracking & ETA: SSE (GET /api/orders/:id/track) backed by Redis Pub/Sub + Haversine urban ETA.
- M6 Payment Webhooks: Raw-body HMAC-SHA256 verification (whsec_aiopen_r2_test), 5-min window, event_id replay protection.
- M7 AI Support: POST /api/support/ask using Gemini tool calling grounded in live DB/Redis + delay classification.
- G1 & G2: Concurrency race pytest suite (tests/test_dispatch_races.py) and 200-order/100-rider simulator (scripts/simulator.py).
- Bonus: 2-order route batching (batch_id), surge-aware multiplier & radius expansion, Redis sliding-window rate limiting.
