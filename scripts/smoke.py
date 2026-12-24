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
        actors = await post(
            "eval/actors",
            body=dict(riders=1, customers=1, restaurants=1, near=pos, rider_capacity=2),
        )
        r, m, a = [actors[k][0] for k in ("riders", "restaurants", "customers")]
        rp = "riders/" + r["id"]
        orders = []
        batches = []
        for i in range(2):
            await post(rp + "/location", r, pos)
            order = await post(
                "orders",
                a,
                dict(
                    restaurant_id=m["id"],
                    total=125,
                    pickup_lat=pos["lat"],
                    pickup_lng=pos["lng"],
                    drop_lat=21.125 + i * 0.001,
                    drop_lng=78.913,
                ),
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            oid = order["id"]
            orders.append(oid)
            await post("payments/webhook", **payment(oid, 125))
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
            accepted = await post(
                rp + "/offers/" + offer["offer_id"] + "/accept", r, {}
            )
            batches.append(accepted.get("batch_id"))
        assert batches[-1], "Missing route batch"
        print("Batch confirmed")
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
                    await post(rp + "/location", r, dict(lat=21.121, lng=78.913))
                if event["type"] == "location_update":
                    assert event["eta_minutes"] > 0
                    print("Live ETA", event["eta_minutes"])
                    break
            else:
                raise RuntimeError("SSE ended")
        modes = []
        for q in ("Where is my order?", "Why is it late?"):
            info = await post("support/ask", a, dict(question=q, order_id=orders[0]))
            assert info["status"] == "PICKED_UP"
            modes.append(info.get("tool_used", "MISSING"))
        print("Support tools", modes)
        for oid in orders:
            result = await post(f"orders/{oid}/status", r, {"status": "DELIVERED"})
            assert result["status"] == "DELIVERED"
        print("Both orders delivered")
        if any(m not in ("fallback", "get_order_snapshot", "get_dispatch_and_eta") for m in modes):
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
