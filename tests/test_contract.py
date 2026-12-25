import asyncio
import uuid
from types import SimpleNamespace

import httpx
import pytest

from app.common import compatible
from scripts.simulator import payment


def test_routes():
    def row(lng):
        return SimpleNamespace(
            status="READY", pickup_lat=23, pickup_lng=77, drop_lat=23, drop_lng=lng
        )

    assert compatible(row(77.01), row(77.012))
    assert not compatible(row(77.01), row(76.93))


@pytest.mark.asyncio
async def test_payment_retry_ownership_and_tracking():
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000/api/", trust_env=False, timeout=15
    ) as c:
        actors = (
            await c.post(
                "eval/actors",
                json=dict(
                    riders=2, restaurants=2, customers=2, near=dict(lat=40, lng=40)
                ),
            )
        ).json()
        a, b = actors["customers"]
        m, n = actors["restaurants"]
        r, s = actors["riders"]

        def auth(x):
            return {"Authorization": "Bearer " + x["token"]}

        headers = {**auth(a), "Idempotency-Key": str(uuid.uuid4())}
        body = {"restaurant_id": m["id"], "total": 100}
        assert (await c.post("orders", headers=auth(a), json=body)).status_code == 422
        res = await asyncio.gather(
            *(c.post("orders", headers=headers, json=body) for _ in range(8))
        )
        assert {x.status_code for x in res} == {201}
        assert len({x.json()["id"] for x in res}) == 1
        oid = res[0].json()["id"]
        path = "orders/" + oid
        assert (
            await c.post("orders", headers=headers, json={**body, "total": 200})
        ).status_code == 409
        assert (await c.get(path, headers=auth(b))).status_code == 403
        assert (await c.get(path + "/track", headers=auth(b))).status_code == 403
        question = dict(order_id=oid, question="Where is it?")
        assert (
            await c.post("support/ask", headers=auth(b), json=question)
        ).status_code == 403
        assert (await c.post("support/ask", headers=auth(a), json=question)).json()[
            "status"
        ] == "PLACED"
        assert (
            await c.get("riders/" + s["id"] + "/offers", headers=auth(r))
        ).status_code == 403

        async def status(x, state):
            return (
                await c.post(path + "/status", headers=auth(x), json={"status": state})
            ).status_code

        assert await status(m, "ACCEPTED") == 409
        assert (await c.post("payments/webhook", **payment(oid, 99))).status_code == 422
        p = payment(oid, 100)
        assert (
            await c.post(
                "payments/webhook", headers=p["headers"], content=p["content"] + b" "
            )
        ).status_code == 401
        paid = await asyncio.gather(
            *(c.post("payments/webhook", **p) for _ in range(4))
        )
        assert sorted(x.status_code for x in paid) == [200, 409, 409, 409]
        assert await status(m, "ACCEPTED") == 200
        assert await status(n, "ACCEPTED") == 403
        assert await status(n, "READY") == 403
        assert await status(m, "READY") == 200
        assert await status(s, "PICKED_UP") == 403

        async def offers(x):
            return (
                await c.get("riders/" + x["id"] + "/offers", headers=auth(x))
            ).json()["offers"]

        for _ in range(30):
            found = [
                (x, f) for x in (r, s) for f in await offers(x) if f["order_id"] == oid
            ]
            if found:
                break
            await asyncio.sleep(0.25)
        assert len(found) == 1
        x, f = found[0]
        assert await status(a, "CANCELLED") == 409
        assert await status(m, "CANCELLED") == 200
        assert (
            await c.post(
                f"riders/{x['id']}/offers/{f['offer_id']}/accept", headers=auth(x)
            )
        ).status_code == 409
        assert "CANCELLED" in (await c.get(path + "/track", headers=auth(a))).text


@pytest.mark.asyncio
async def test_surge_expiry_and_retry():
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000/api/", timeout=15, trust_env=False
    ) as c:
        point = dict(lat=13, lng=73)
        payload = dict(
            riders=2, rider_capacity=1, restaurants=1, customers=1, near=point
        )
        actors = (await c.post("eval/actors", json=payload)).json()
        m, a = actors["restaurants"][0], actors["customers"][0]
        near, far = actors["riders"]

        def auth(x):
            return {"Authorization": "Bearer " + x["token"]}

        def rp(x):
            return "riders/" + x["id"]

        for rider, lat in [(near, 13.1), (far, 13.11)]:
            assert (
                await c.post(
                    rp(rider) + "/location",
                    headers=auth(rider),
                    json=dict(lat=lat, lng=73),
                )
            ).status_code == 200
        order = (
            await c.post(
                "orders",
                headers={**auth(a), "Idempotency-Key": str(uuid.uuid4())},
                json=dict(
                    restaurant_id=m["id"], pickup_lat=13, pickup_lng=73, total=50
                ),
            )
        ).json()
        oid = order["id"]
        path = f"orders/{oid}"
        assert (await c.post("payments/webhook", **payment(oid, 50))).status_code == 200
        assert (
            await c.post(path + "/status", headers=auth(m), json=dict(status="READY"))
        ).status_code == 200

        async def poll(rider):
            for _ in range(25):
                rows = (await c.get(rp(rider) + "/offers", headers=auth(rider))).json()[
                    "offers"
                ]
                for f in rows:
                    if f["order_id"] == oid:
                        return rp(rider) + "/offers/" + f["offer_id"] + "/accept"
                await asyncio.sleep(0.3)
            raise AssertionError("No offer")

        first = await poll(near)
        assert (await c.get(path, headers=auth(a))).json()["surge_multiplier"] > 1
        await asyncio.sleep(30.1)
        assert (await c.post(first, headers=auth(near))).status_code == 410
        second = await poll(far)
        assert (await c.post(second, headers=auth(far))).status_code == 200
        assert (
            await c.post(
                path + "/status", headers=auth(a), json=dict(status="CANCELLED")
            )
        ).status_code == 409
        assert (
            await c.post(
                path + "/status", headers=auth(m), json=dict(status="CANCELLED")
            )
        ).status_code == 200


@pytest.mark.asyncio
async def test_independent_limits():
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000/api/", timeout=15, trust_env=False
    ) as c:
        pos = dict(lat=41, lng=20)
        actors = (
            await c.post(
                "eval/actors", json=dict(riders=2, customers=0, restaurants=0, near=pos)
            )
        ).json()
        a, b = actors["riders"]

        async def ping(r):
            return await c.post(
                "riders/" + r["id"] + "/location",
                headers={"Authorization": "Bearer " + r["token"]},
                json=pos,
            )

        for _ in range(60):
            assert (await ping(a)).status_code == 200
        assert (await ping(a)).status_code == 429
        assert (await ping(b)).status_code == 200


@pytest.mark.asyncio
async def test_totals_and_admin_delays():
    from app.auth import create_token

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000/api/", trust_env=False
    ) as c:
        users = (
            await c.post(
                "eval/actors",
                json=dict(
                    riders=1, restaurants=1, customers=1, near=dict(lat=20, lng=30)
                ),
            )
        ).json()
        for group in ("restaurants", "riders", "customers"):
            h = {"Authorization": "Bearer " + users[group][0]["token"]}
            assert (await c.get("support/delays", headers=h)).status_code == 403
        assert (await c.get("support/delays")).status_code == 401
        h["Idempotency-Key"] = str(uuid.uuid4())
        body = dict(
            restaurant_id=users["restaurants"][0]["id"],
            items=[dict(price=12.35, qty=3)],
        )
        assert (
            await c.post("orders", headers=h, json=dict(**body, total=1))
        ).status_code == 422
        order = (await c.post("orders", headers=h, json=body)).json()
        assert order["total"] == 37.05
        admin = {"Authorization": "Bearer " + create_token("test", "admin")}

        async def reasons():
            result = await c.get("support/delays", headers=admin)
            return {
                row["order_id"]: row["delay_reason"] for row in result.json()["orders"]
            }

        assert (await reasons())[order["id"]] == "PAYMENT_PENDING"
        assert (
            await c.post(
                "orders/" + order["id"] + "/status",
                headers=h,
                json={"status": "CANCELLED"},
            )
        ).status_code == 200
        assert order["id"] not in await reasons()


def test_dispatch_rounds():
    from app.services.dispatch_worker import prioritize

    offers = []
    for expected in ("a", "b", "c", "a", "b", "c"):
        nearby = [("a", 1), ("b", 2), ("c", 18)]
        prioritize(nearby, offers)
        assert nearby[0][0] == expected
        offers.append(SimpleNamespace(rider_id=expected))
    nearby = [("a", 1), ("new", 30)]
    prioritize(nearby, offers)
    assert nearby[0][0] == "new"


@pytest.mark.asyncio
async def test_readiness():
    async with httpx.AsyncClient(trust_env=False, timeout=12) as c:
        result = await c.get("http://127.0.0.1:8000/readyz")
        assert result.status_code == 200 and result.json()["status"] == "ready"


@pytest.mark.asyncio
async def test_unavailable_cache(monkeypatch):
    from app.main import readiness, redis_client

    async def unavailable():
        raise ConnectionError("private details")

    monkeypatch.setattr(redis_client, "ping", unavailable)
    from app.database import engine

    try:
        result = await readiness()
        assert result.status_code == 503
        assert b"private details" not in result.body
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_offline_nearest_and_fresh_candidate():
    import time
    from redis.asyncio import from_url
    from app.config import settings

    pos = dict(lat=9, lng=100)

    def auth(actor):
        return {"Authorization": "Bearer " + actor["token"]}

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000/api/", trust_env=False, timeout=10
    ) as c:
        group = (
            await c.post(
                "eval/actors", json=dict(near=pos, customers=1, restaurants=1, riders=3)
            )
        ).json()
        stale, near, far = group["riders"]
        a, m = group["customers"][0], group["restaurants"][0]
        for i, r in enumerate((stale, near, far)):
            await_ping = await c.post(
                "riders/" + r["id"] + "/location",
                headers=auth(r),
                json=dict(lat=9 + i * 0.01, lng=100),
            )
            assert await_ping.status_code == 200
        async with from_url(settings.REDIS_URL, decode_responses=True) as redis:
            await redis.zadd("riders:heartbeat", {stale["id"]: time.time() - 61})
        o = (
            await c.post(
                "orders",
                headers={**auth(a), "Idempotency-Key": str(uuid.uuid4())},
                json=dict(restaurant_id=m["id"], total=5, pickup_lat=9, pickup_lng=100),
            )
        ).json()
        oid = o["id"]
        assert (await c.post("payments/webhook", **payment(oid, 5))).status_code == 200
        path = "orders/" + oid + "/status"
        assert (
            await c.post(path, headers=auth(m), json=dict(status="READY"))
        ).status_code == 200

        async def offered(r):
            items = (
                await c.get("riders/" + r["id"] + "/offers", headers=auth(r))
            ).json()["offers"]
            return any(f["order_id"] == oid for f in items)

        for _ in range(30):
            if await offered(near):
                break
            await asyncio.sleep(0.15)
        assert await offered(near)
        assert not await offered(stale) and not await offered(far)
        assert (
            await c.post(path, headers=auth(m), json=dict(status="CANCELLED"))
        ).status_code == 200


def test_expired_signature_and_delay_labels():
    import time
    from datetime import timedelta
    from app.models import utcnow
    from app.routers.support import delay_reason
    from app.routers.payments import verify_signature
    from app.errors import AppError

    with pytest.raises(AppError) as e:
        verify_signature(b"{}", f"t={int(time.time())-301},v1=bad", "mock")
    assert e.value.code == "EXPIRED_SIGNATURE"
    for state, minutes, rider, stale, expected in [
        ("PLACED", 1, None, False, "PAYMENT_PENDING"),
        ("ACCEPTED", 16, None, False, "KITCHEN_DELAY"),
        ("READY", 6, None, False, "NO_RIDER_AVAILABLE"),
        ("READY", 1, "a", True, "LOCATION_STALE"),
        ("PICKED_UP", 26, "a", False, "RIDER_EN_ROUTE_DELAY"),
        ("DELIVERED", 60, "a", True, "NONE"),
    ]:
        order = SimpleNamespace(
            status=state,
            updated_at=utcnow() - timedelta(minutes=minutes),
            rider_id=rider,
        )
        assert delay_reason(order, 0, stale) == expected
