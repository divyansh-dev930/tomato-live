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
        assert await status(a, "CANCELLED") == 200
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
