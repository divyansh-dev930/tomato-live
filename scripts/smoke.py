"""Create two synthetic orders, check real SSE and report AI tool selection."""

import argparse
import asyncio
import json
import uuid

import httpx

from scripts.simulator import payment


async def smoke(base):
    async with httpx.AsyncClient(
        base_url=base.rstrip("/") + "/api/", timeout=45, trust_env=False
    ) as c:

        async def post(path, user=None, body=None, **opts):
            headers = opts.pop("headers", {})
            if user:
                headers["Authorization"] = "Bearer " + user["token"]
            response = await c.post(path, headers=headers, json=body, **opts)
            response.raise_for_status()
            return response.json()

        pos = {"lat": 21.117, "lng": 78.912}
        if base.startswith("https"):
            # Separate consecutive live tests from earlier synthetic riders.
            pos["lat"] += (uuid.uuid4().int % 20) * 0.7
        actors = await post(
            "eval/actors",
            body=dict(riders=1, customers=1, restaurants=1, near=pos, rider_capacity=2),
        )
        r, m, a = [actors[k][0] for k in ("riders", "restaurants", "customers")]
        assert set(actors) == {"riders", "customers", "restaurants"}
        assert set(r) == {"id", "token", "capacity"} and r["capacity"] == 2
        assert set(m) == set(a) == {"id", "token"}
        rp = "riders/" + r["id"]
        # Both pickups are ~11.1 km away, outside the normal 10 km search.
        pickup_lat = pos["lat"] + 0.1
        auth = {"Authorization": "Bearer " + a["token"]}
        bad = await c.post(
            "orders",
            headers={**auth, "Idempotency-Key": str(uuid.uuid4())},
            json=dict(restaurant_id=m["id"], items=[dict(price=125, qty=1)], total=1),
        )
        assert (
            bad.status_code == 422 and bad.json()["error"]["code"] == "TOTAL_MISMATCH"
        )
        assert (await c.get("support/delays", headers=auth)).status_code == 403
        print("Actor contract, amount validation and role checks passed")
        orders = []
        batches = []
        for i in range(2):
            ping = await c.post(
                rp + "/location",
                headers={"Authorization": "Bearer " + r["token"]},
                json=pos,
            )
            ping.raise_for_status()
            assert ping.headers["X-RateLimit-Limit"] == "60"
            assert int(ping.headers["X-RateLimit-Remaining"]) < 60
            order = await post(
                "orders",
                a,
                dict(
                    restaurant_id=m["id"],
                    total=125,
                    pickup_lat=pickup_lat,
                    pickup_lng=pos["lng"],
                    drop_lat=pickup_lat + 0.008 + i * 0.001,
                    drop_lng=78.913,
                ),
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            oid = order["id"]
            orders.append(oid)
            assert order["status"] == "PLACED" and order["total"] == 125
            event = payment(oid, 125)
            await post("payments/webhook", **event)
            assert (await c.post("payments/webhook", **event)).status_code == 409
            retry = await post(f"orders/{oid}/status", m, {"status": "ACCEPTED"})
            assert retry["status"] == "ACCEPTED"
            await post(f"orders/{oid}/status", m, {"status": "READY"})
            for _ in range(20):
                response = await c.get(
                    rp + "/offers", headers={"Authorization": "Bearer " + r["token"]}
                )
                response.raise_for_status()
                offer = next(
                    (f for f in response.json()["offers"] if f["order_id"] == oid), None
                )
                if offer:
                    break
                await asyncio.sleep(0.5)
            if not offer:
                raise RuntimeError("No offer received by test rider")
            assert set(offer) == {"offer_id", "order_id"}
            current = (
                (await c.get("orders/" + oid, headers=auth)).raise_for_status().json()
            )
            assert current["surge_multiplier"] > 1, "Use an isolated evaluation area"
            cancel = await c.post(
                f"orders/{oid}/status", headers=auth, json={"status": "CANCELLED"}
            )
            assert cancel.status_code == 409
            accepted = await post(
                rp + "/offers/" + offer["offer_id"] + "/accept", r, {}
            )
            batches.append(accepted.get("batch_id"))
        assert batches[-1], "Missing route batch"
        print(
            "Surge, batch, replay protection, cancellation and limit headers confirmed"
        )
        await post(rp + "/location", r, dict(lat=pickup_lat, lng=pos["lng"]))
        for oid in orders:
            state = await post(f"orders/{oid}/status", r, {"status": "PICKED_UP"})
            assert state["batch_id"] == batches[-1]
        async with c.stream(
            "GET",
            f"orders/{orders[0]}/track",
            headers={"Authorization": "Bearer " + a["token"]},
        ) as stream:
            stream.raise_for_status()
            async for line in stream.aiter_lines():
                if not line.startswith("data: "):
                    continue
                event = json.loads(line[6:])
                if event["type"] == "snapshot":
                    await post(
                        rp + "/location", r, dict(lat=pickup_lat + 0.004, lng=78.913)
                    )
                if event["type"] == "location_update":
                    assert event["eta_minutes"] > 0
                    print("Live ETA", event["eta_minutes"])
                    break
            else:
                raise RuntimeError("SSE ended")
        async with c.stream(
            "GET",
            f"orders/{orders[0]}/track",
            headers={"Authorization": "Bearer " + a["token"]},
        ) as reconnect:
            reconnect.raise_for_status()
            async for line in reconnect.aiter_lines():
                if line.startswith("data: "):
                    snapshot = json.loads(line[6:])
                    assert snapshot["type"] == "snapshot"
                    assert snapshot["status"] == "PICKED_UP"
                    assert snapshot["order_id"] == orders[0]
                    print("SSE reconnect confirmed")
                    break
            else:
                raise RuntimeError("No reconnect snapshot")
        modes = []
        for q in ("Where is my order?", "Why is it late?"):
            info = await post("support/ask", a, dict(question=q, order_id=orders[0]))
            assert info["status"] == "PICKED_UP" and info["order_id"] == orders[0]
            assert info["delay_reason"] in {
                "NONE",
                "LOCATION_STALE",
                "RIDER_EN_ROUTE_DELAY",
            }
            modes.append(info.get("tool_used", "MISSING"))
        print("Support tools", modes)
        for oid in orders:
            result = await post(f"orders/{oid}/status", r, {"status": "DELIVERED"})
            assert result["status"] == "DELIVERED"
        print("Both orders delivered")
        if any(
            m not in ("fallback", "get_order_snapshot", "get_dispatch_and_eta")
            for m in modes
        ):
            raise SystemExit("Missing or invalid tool_used. Check Render deployment.")
        if "fallback" in modes and base.startswith("https"):
            raise SystemExit("Check Gemini key, model and quota. Fallback detected.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--live", action="store_true", help="Writes two test orders on Render"
    )
    args = parser.parse_args()
    asyncio.run(
        asyncio.wait_for(
            smoke(
                "https://tomato-live-bk91.onrender.com"
                if args.live
                else "http://127.0.0.1:8000"
            ),
            150,
        )
    )
