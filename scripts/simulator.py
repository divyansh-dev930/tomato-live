"""Synthetic local workload. Use a dedicated empty PostgreSQL and Redis pair."""

import argparse
import asyncio
import hmac
import json
import math
import random
import time
import uuid
from collections import Counter

import httpx


def payment(oid, amount):
    raw = json.dumps(
        dict(
            id=str(uuid.uuid4()),
            type="payment.succeeded",
            data=dict(order_id=oid, amount=amount),
        )
    ).encode()
    t = str(int(time.time()))
    sig = hmac.digest(b"whsec_aiopen_r2_test", t.encode() + b"." + raw, "sha256").hex()
    return dict(
        content=raw,
        headers={"X-Signature": f"t={t},v1={sig}", "Content-Type": "application/json"},
    )


async def run(client, args):
    results = Counter()
    ready, accepted, loads = {}, {}, Counter()
    delays = []
    done = set()
    tasks = []
    base = dict(lat=23.2599, lng=77.4126)

    async def api(path, user=None, body=None, **opts):
        headers = opts.pop("headers", {})
        if user:
            headers["Authorization"] = "Bearer " + user["token"]
        r = await client.request(
            "POST" if body is not None or opts else "GET",
            path,
            json=body,
            headers=headers,
            **opts,
        )
        results[str(r.status_code)] += 1
        r.raise_for_status()
        return r.json()

    actors = await api(
        "eval/actors",
        body=dict(
            riders=100, customers=20, restaurants=10, near=base, rider_capacity=2
        ),
    )
    start = time.monotonic()

    async def place(i):
        await asyncio.sleep(
            max(0, start + args.seconds * i / args.orders - time.monotonic())
        )
        m = actors["restaurants"][i % 10]
        c = actors["customers"][i % 20]
        order = await api(
            "orders",
            c,
            dict(restaurant_id=m["id"], total=100, drop_lat=23.265, drop_lng=77.415),
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        oid = order["id"]
        await api("payments/webhook", **payment(oid, order["total"]))
        ready[oid] = time.monotonic()
        await api(f"orders/{oid}/status", m, dict(status="READY"))
        results["created"] += 1

    async def finish(oid, rider):
        for state in ["PICKED_UP", "DELIVERED"]:
            await asyncio.sleep(1.5)
            result = await api(f"orders/{oid}/status", rider, dict(status=state))
            if result["rider_id"] != rider["id"] or result["status"] != state:
                raise RuntimeError("assignment mismatch")
        loads[rider["id"]] -= 1
        done.add(oid)

    async def drive(i, r):
        rid = r["id"]
        path = "riders/" + rid
        lat, lng = base.values()
        await asyncio.sleep(i / 100)
        tick = 0
        while len(done) < args.orders:
            if time.monotonic() >= tick:
                tick = time.monotonic() + 5
                lat += random.uniform(-0.001, 0.001)
                lng += random.uniform(-0.001, 0.001)
                await api(path + "/location", r, dict(lat=lat, lng=lng))
                results["pings"] += 1
            for offer in (await api(path + "/offers", r))["offers"]:
                oid = offer["order_id"]
                if oid not in ready:
                    continue
                result = await api(
                    path + "/offers/" + offer["offer_id"] + "/accept", r, {}
                )
                if oid in accepted:
                    results["double"] += 1
                if result.get("batch_id"):
                    results["batch_accepts"] += 1
                accepted[oid] = rid
                delays.append(time.monotonic() - ready[oid])
                loads[rid] += 1
                if loads[rid] > r["capacity"]:
                    results["capacity"] += 1
                tasks.append(asyncio.create_task(finish(oid, r)))
            await asyncio.sleep(1)

    tasks.extend(
        asyncio.create_task(drive(i, r)) for i, r in enumerate(actors["riders"])
    )
    tasks.extend(asyncio.create_task(place(i)) for i in range(args.orders))
    try:
        while len(done) < args.orders and time.monotonic() - start < args.seconds + 90:
            for t in tasks:
                if t.done():
                    t.result()
            await asyncio.sleep(0.2)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        delays.sort()
        print(
            json.dumps(
                dict(
                    http_and_events=dict(results),
                    assigned=len(accepted),
                    delivered=len(done),
                    double_assignments=results["double"],
                    capacity_violations=results["capacity"],
                    elapsed_s=round(time.monotonic() - start, 2),
                    dispatch_seconds={
                        str(p): round(delays[math.ceil(p * len(delays) / 100) - 1], 3)
                        for p in (50, 95, 99)
                        if delays
                    },
                ),
                indent=2,
            )
        )
    if args.deadline and time.monotonic() - start > args.deadline:
        raise SystemExit("Delivery deadline exceeded")
    if len(done) != args.orders or results["capacity"] or results["double"]:
        raise SystemExit(1)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--deadline", type=float, default=0)
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000/api/", timeout=30, trust_env=False
    ) as client:
        await run(client, parser.parse_args())


if __name__ == "__main__":
    asyncio.run(main())
