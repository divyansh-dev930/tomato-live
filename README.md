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

## Live Deployment
- **Base URL / Swagger UI:** https://tomato-live-bk91.onrender.com
- **Health Check:** https://tomato-live-bk91.onrender.com/health

## Test Logins / Auth Setup
Use `POST /api/eval/actors` (with `ENABLE_EVAL_HOOKS=true`) to create test actors and obtain valid JWTs for each role:
- **Customer:** `role: "customer"` - place orders, track live SSE stream, query `/api/support/ask`
- **Restaurant:** `role: "restaurant"` - accept orders and mark orders `READY`
- **Rider:** `role: "rider"` - send GPS pings, accept/reject dispatch offers, mark `PICKED_UP` / `DELIVERED`
- **Admin:** `role: "admin"` - inspect system state and ops delay classifications

Pass the returned JWT in the `Authorization: Bearer <token>` header (or click **Authorize** in Swagger UI).

## AI Usage Log
- **Architecture & Concurrency Design:** Used AI assistance to review PostgreSQL `SELECT FOR UPDATE` locking order, Redis GEO/pipeline patterns, and 30-second offer timeout sweep logic.
- **Debugging & Deployment:** Used AI assistance to troubleshoot Render deployment, UTF-8 BOM encoding issues, root-path redirect to `/docs`, and CORS middleware configuration.
- **Testing & Verification:** Used AI assistance to structure dispatch-race `pytest` cases and verify rubric coverage.
