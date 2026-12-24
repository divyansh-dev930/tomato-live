# Tomato Live

FastAPI delivery backend with PostgreSQL dispatch jobs, Redis GEO, server-sent events and Gemini function selection.

[Swagger](https://tomato-live-bk91.onrender.com/docs) · [Health](https://tomato-live-bk91.onrender.com/health) · [Architecture](ARCHITECTURE.md)

## Reproduce the audit

Use Docker Compose v2 with a dedicated test project. The API runs inside the container. These commands create synthetic actors and orders only in that stack. The database lives in temporary memory. The workflow in .github/workflows runs the same checks on GitHub.

```powershell
docker compose -p tomatoaudit -f compose.audit.yml up -d --build --wait
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m pytest -q
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m scripts.smoke
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m scripts.simulator --orders 200 --seconds 120
docker compose -p tomatoaudit -f compose.audit.yml down -v
docker compose -p tomatoaudit -f compose.audit.yml up -d --wait
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m scripts.simulator --orders 300 --seconds 100 --deadline 120
docker compose -p tomatoaudit -f compose.audit.yml down -v
```

The second run schedules submissions across 100 seconds, leaving 20 seconds for completion. Use --seconds 120 for a full two-minute arrival window. The simulator polls offers once per second per rider and aims for a location update every five seconds. It reports completion time including drain, HTTP counts, observed assignments, capacity violations and dispatch percentiles. Compare elapsed_s to 120 separately. The simulator observes API responses and uses accelerated deliveries. It cannot certify every database invariant or predict hosted latency. Run each workload on fresh services.

## Native development

Use Python 3.11 or 3.12, PostgreSQL 16 and Redis 6.2 or later. Create a dedicated development database. Never point tests at the hosted database.

```powershell
python -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

On Linux or macOS use python3 -m venv venv and venv/bin/python. Set DATABASE_URL with the postgresql+asyncpg driver, REDIS_URL and an independent random JWT_SECRET of at least 32 characters. Keep secrets outside Git. Start with python -m uvicorn app.main:app using the environment's interpreter. The default port is 8000. For a local admin test, run the following with the same isolated development environment. Keep the resulting bearer private.

```sh
python -c "from app.auth import create_token; print(create_token('local-admin','admin'))"
```

## Test access and API

Enable ENABLE_EVAL_HOOKS=true on the evaluation deployment and set WEBHOOK_SECRET to the published mock value whsec_aiopen_r2_test. Disable test hooks and change the mock secret outside evaluation. Set GEMINI_API_KEY privately and choose an available function-calling model through GEMINI_MODEL. RATE_LIMIT_PER_MIN defaults to 300.

1. POST /api/eval/actors with the JSON below. Copy a returned token into Swagger Authorize. Use each role's own token. The hook does not create admins.

```json
{"riders":2,"restaurants":1,"customers":2,"near":{"lat":23.2599,"lng":77.4126},"rider_capacity":2}
```

2. As customer, POST /api/orders with Idempotency-Key set to a fresh UUID and body {"restaurant_id":"REPLACE","total":125}. Supply a positive total or priced items such as [{"price":125,"qty":1}]. Optional pickup_lat, pickup_lng, drop_lat and drop_lng override actor coordinates. Read with GET /api/orders/{id}.
3. POST /api/payments/webhook with a signed payment.succeeded event. See payment() in scripts/simulator.py for byte-exact signing. The amount must equal the stored total. Payment moves PLACED to ACCEPTED.
4. As the restaurant, POST /api/orders/{id}/status with {"status":"READY"}. As the rider POST /api/riders/{id}/location with {"lat":23.2599,"lng":77.4126} every five seconds. GET /api/riders/{id}/offers and POST /api/riders/{id}/offers/{offerId}/accept within 30 seconds. Mark PICKED_UP and DELIVERED using the assigned rider.
5. For SSE, use curl -N with an Authorization bearer header on GET /api/orders/{id}/track. POST /api/support/ask with {"order_id":"REPLACE","question":"Why is my order late?"}. Check tool_used, delay_reason and eta_minutes.
6. With dependencies installed, python -m scripts.smoke --live writes two mock orders to the linked Render evaluation instance. It requires a fresh test area with an available rider. It checks batching, SSE, support and delivery, then flags any fallback. A failed run can leave test records. The default command targets localhost only.

## Status and AI usage

Implemented role and ownership checks, order retries, GEO freshness, queued dispatch, SSE, signed payments, support tools, race tests, moving riders, route batching, supply-aware dispatch and throttling. Hosted tool execution, performance and uptime require live verification. Check the workflow logs for measured results. No official score is claimed.

AI assistance covered the original design, debugging, repository review, implementation revisions, tests, workload generation and documentation. The support endpoint uses Gemini to choose a server-side function. The server binds the authorized order ID and renders verified facts. A missing or failed provider returns a clearly labeled fallback.
