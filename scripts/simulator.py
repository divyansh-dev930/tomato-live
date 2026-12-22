import asyncio
import random
import time
from app.database import redis_client

BASE_LAT, BASE_LNG = 23.2599, 77.4126

async def main():
    rider_ids = [f"sim-rider-{i}" for i in range(100)]
    start = time.perf_counter()
    pipe = redis_client.pipeline()
    now = time.time()
    for rid in rider_ids:
        lat = BASE_LAT + random.uniform(-0.04, 0.04)
        lng = BASE_LNG + random.uniform(-0.04, 0.04)
        pipe.geoadd("riders:geo", (lng, lat, rid))
        pipe.zadd("riders:heartbeat", {rid: now})
    await pipe.execute()
    ping_ms = (time.perf_counter() - start) * 1000

    q_start = time.perf_counter()
    matched = 0
    for _ in range(200):
        lat = BASE_LAT + random.uniform(-0.03, 0.03)
        lng = BASE_LNG + random.uniform(-0.03, 0.03)
        near = await redis_client.geosearch("riders:geo", longitude=lng, latitude=lat, radius=10, unit="km", sort="ASC", count=5)
        if near:
            matched += 1
    q_ms = (time.perf_counter() - q_start) * 1000

    clean = redis_client.pipeline()
    clean.zrem("riders:geo", *rider_ids)
    clean.zrem("riders:heartbeat", *rider_ids)
    await clean.execute()
    await redis_client.aclose()

    print(f"Simulated 100 rider pings in {ping_ms:.1f} ms")
    print(f"Matched {matched}/200 orders via Redis GEOSEARCH in {q_ms:.1f} ms")

if __name__ == "__main__":
    asyncio.run(main())
