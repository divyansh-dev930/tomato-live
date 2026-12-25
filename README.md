# Tomato Live

FastAPI delivery backend with PostgreSQL dispatch jobs, Redis GEO, server-sent events and Gemini function selection.

[Swagger](https://tomato-live-bk91.onrender.com/docs) · [Health](https://tomato-live-bk91.onrender.com/health) · [Architecture](ARCHITECTURE.md)

## Reproduce the audit

Use Docker Compose v2 with a dedicated test project. The API runs inside the container. These commands create synthetic actors and orders only in that stack. The database lives in temporary memory. The workflow in .github/workflows runs the same checks on GitHub.

```powershell
docker compose -p tomatoaudit -f compose.audit.yml up -d --build --wait
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m pytest -q
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m scripts.smoke
docker compose -p tomatoaudit -f compose.audit.yml down -v
docker compose -p tomatoaudit -f compose.audit.yml up -d --wait
docker compose -p tomatoaudit -f compose.audit.yml exec -T api python -m scripts.simulator --orders 200 --seconds 60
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

## Test logins and API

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

## Evaluation access

| Role | How to sign in using Swagger Authorize |
| --- | --- |
| Customer | Use the token from customers[0] of the actor request above. |
| Restaurant | Use restaurants[0] and create the order with its matching ID. |
| Rider | Use riders[0] with its own location and offer paths. |
| Admin | Request a private bearer from the deployment owner. No public admin creation route exists. |

After secret rotation issue fresh tokens. In the trusted deployment environment run the local admin command above with a unique evaluator ID in place of local-admin. Send only the resulting token via an approved private channel. Tokens expire after 30 days, so renew before January 31 if issued in December. Never post tokens in public logs, issues or docs.

## Feature status for the revision

| Feature | Status | How to check |
| --- | --- | --- |
| Orders and signed payment | Implemented | A paid restaurant ACCEPTED retry returns 200. Mismatched item totals return 422. Customer cancellation closes at READY with 409. Total-only requests still work. |
| Rider assignment | Implemented | Fresh eligible riders with the fewest previous offers go first on retry. Run the race suite and simulator. |
| Location, SSE and ETA | Implemented | Run the two-order smoke check to observe a moving rider. |
| Batching, surge and rate limits | Implemented | Run the contract suite and smoke check. Judge bonus allocation is unknown. |
| AI tools | Configurable | Set GEMINI_MODEL=gemini-3.5-flash-lite and a private API key. Run the live smoke check and inspect tool_used for both questions. |
| Delay report | Added in this revision | GET /api/support/delays?limit=100&offset=0 requires admin. Returns orders with order_id, status, expired_offers and delay_reason, including NONE. Maximum page size is 500. |
| Availability | Monitoring configured | GitHub Actions checks application health and database readiness. Free hosting may experience cold starts. The workflow checks every two hours on a best-effort basis and stops HTTP calls after January 31, 2027 IST. Remove the schedule after evaluation. |

The health endpoint only checks application responsiveness. Use GET /readyz to check PostgreSQL and Redis. The live smoke test creates two synthetic orders and checks ACCEPTED retries, batching, SSE location delivery, reconnect snapshots and Gemini tool usage. Verify database expiry, Redis quota and service hours separately. Check the deployed commit in /health before testing. The supplied brief requires real tool calls and does not list individual function identifiers. The two existing function names are preserved.

## AI usage log

| Work | Assistance | Verification |
| --- | --- | --- |
| Original implementation | AI helped with design, debugging, tests and documentation as described above. | See the original audit workflow and LOCAL_RESULTS.json. |
| December 25 revision | ChatGPT assisted with source review, dispatch ordering, idle wakeups, location caching, dependency readiness, SSE reconnect verification, status checks, delay reporting, regression tests and documentation. | Run pytest and the simulator on fresh services. Repeat the live smoke check after deployment. |
| Runtime support | Gemini selects a function. Server code authorizes access and constructs the answer. | Inspect tool_used and compare status with the order. Local tests without a key explicitly return fallback. |

## Round 2 verification guide

| Brief | Behavior and evidence |
| --- | --- |
| M1 | JWT customer, restaurant, rider and admin. Errors use error.code, error.message and error.details. See tests/test_contract.py for role and ownership checks. |
| M2 | POST /api/orders requires Idempotency-Key. A first successful payment advances PLACED to ACCEPTED. A repeat ACCEPTED by the owning restaurant is a no-op. READY, PICKED_UP and DELIVERED follow. Customers may cancel before READY. Restaurants and admins may cancel through READY. |
| M3 | POST /api/riders/{id}/location accepts lat and lng every five seconds. Heartbeats aged 60 seconds or more are ineligible even before cleanup. The nearest-rider test injects an old heartbeat. |
| M4 and G1 | PostgreSQL stores jobs together with READY transitions. Async workers send one 30-second offer at a time. GET /api/riders/{id}/offers lists offer_id and order_id. POST /api/riders/{id}/offers/{offerId}/accept locks the order, offer and rider. See tests/test_dispatch_races.py. |
| M5 | GET /api/orders/{id}/track streams SSE snapshots and updates. The smoke test moves a rider, checks ETA and reconnects. |
| M6 | POST /api/payments/webhook accepts payment.succeeded. X-Signature carries t and v1. The HMAC input is ASCII timestamp, a literal dot and unchanged body bytes. A second event with the same ID returns 409 without another transition. |
| M7 | POST /api/support/ask takes order_id and question. Gemini chooses get_order_snapshot or get_dispatch_and_eta. The server supplies the authorized ID. The admin report classifies open orders. A fallback does not pass the live smoke test. |
| G2 and concurrency | Run 200 orders and 100 moving riders, then 300 orders and 100 moving riders on a fresh stack. See REVISION_RESULTS.json for local results. |
| Bonus | The smoke test starts a rider roughly 11 km away to exercise surge radius expansion, checks two compatible orders on one route and verifies rate-limit headers. The local test suite checks HTTP 429 and independent rider limits. |

For a status update, POST /api/orders/{id}/status with a JSON status field. GET /api/orders/{id} returns the current order including id, status and total. To see a live order stream with your own temporary credentials, use this PowerShell command after setting the two variables locally.

```powershell
curl.exe -N -H "Authorization: Bearer $CustomerToken" "https://tomato-live-bk91.onrender.com/api/orders/$OrderId/track"
```

The actor generator and published webhook fixture allow synthetic activity. Use an isolated evaluation deployment. Never connect this mock payment endpoint to real orders. Disable evaluation hooks and replace the fixture outside evaluation.
