import asyncio
import time
from datetime import datetime, timedelta, timezone
from sqlalchemy import select
from app.database import AsyncSessionLocal, redis_client
from app.models import Order, Actor, DispatchOffer

OFFER_TIMEOUT_SECONDS = 30
OFFLINE_THRESHOLD_SECONDS = 60

async def prune_offline_riders():
    cutoff = time.time() - OFFLINE_THRESHOLD_SECONDS
    stale_riders = await redis_client.zrangebyscore("riders:heartbeat", "-inf", cutoff)
    if stale_riders:
        pipe = redis_client.pipeline()
        pipe.zrem("riders:heartbeat", *stale_riders)
        pipe.zrem("riders:geo", *stale_riders)
        await pipe.execute()

async def dispatch_order(order_id: str):
    async with AsyncSessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order or order.status != "READY" or order.rider_id is not None:
            return

        # Skip if there is already an active non-expired offer for this order
        now = datetime.now(timezone.utc)
        active_res = await db.execute(
            select(DispatchOffer).where(
                DispatchOffer.order_id == order_id,
                DispatchOffer.status == "PENDING",
                DispatchOffer.expires_at > now,
            )
        )
        if active_res.scalar_one_or_none():
            return

        # Find riders who already had an expired/rejected offer for this order
        prev_res = await db.execute(select(DispatchOffer.rider_id).where(DispatchOffer.order_id == order_id))
        tried_riders = set(prev_res.scalars().all())

        # Search nearest online riders in Redis GEO (expand radius under surge)
        radius_km = 15.0 if order.surge_multiplier > 1.0 else 10.0
        nearby = await redis_client.geosearch(
            "riders:geo",
            longitude=order.pickup_lng,
            latitude=order.pickup_lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            count=30,
        )

        # Fallback: expand to 50km if none found nearby
        if not nearby:
            nearby = await redis_client.geosearch(
                "riders:geo",
                longitude=order.pickup_lng,
                latitude=order.pickup_lat,
                radius=50.0,
                unit="km",
                sort="ASC",
                count=30,
            )

        cutoff = time.time() - OFFLINE_THRESHOLD_SECONDS
        for candidate_id in nearby:
            if candidate_id in tried_riders:
                continue
            hb = await redis_client.zscore("riders:heartbeat", candidate_id)
            if not hb or hb < cutoff:
                continue

            rider = await db.get(Actor, candidate_id)
            if not rider or rider.active_orders >= rider.capacity:
                continue

            offer = DispatchOffer(
                order_id=order.id,
                rider_id=rider.id,
                status="PENDING",
                expires_at=now + timedelta(seconds=OFFER_TIMEOUT_SECONDS),
            )
            db.add(offer)
            await db.commit()
            return

        # No rider available right now -> requeue after short backoff
        await asyncio.sleep(2)
        await redis_client.rpush("dispatch:queue", order_id)

async def expire_timed_out_offers():
    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as db:
        res = await db.execute(
            select(DispatchOffer).where(
                DispatchOffer.status == "PENDING",
                DispatchOffer.expires_at <= now,
            )
        )
        expired_offers = res.scalars().all()
        requeue_ids = set()
        for offer in expired_offers:
            offer.status = "EXPIRED"
            requeue_ids.add(offer.order_id)
        if expired_offers:
            await db.commit()
            for oid in requeue_ids:
                await redis_client.rpush("dispatch:queue", oid)

async def dispatch_worker_loop():
    last_maintenance = 0.0
    while True:
        try:
            now = time.time()
            if now - last_maintenance >= 5.0:
                await prune_offline_riders()
                await expire_timed_out_offers()
                last_maintenance = now

            item = await redis_client.blpop("dispatch:queue", timeout=2)
            if item:
                _, order_id = item
                await dispatch_order(order_id)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"[dispatch_worker] error: {e}")
            await asyncio.sleep(1)
