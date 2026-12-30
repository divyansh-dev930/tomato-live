from collections import Counter
import asyncio
import logging
import time
from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from app.database import AsyncSessionLocal, redis_client
from app.models import Actor, DispatchJob, DispatchOffer, Order, utcnow


async def schedule(db, oid):
    await db.execute(
        insert(DispatchJob)
        .values(order_id=oid)
        .on_conflict_do_update(index_elements=["order_id"], set_={"due": utcnow()})
    )


def prioritize(nearby, offers):
    attempts = Counter(f.rider_id for f in offers)
    nearby.sort(key=lambda pair: attempts[pair[0]])
    return attempts


async def process(db):
    now = utcnow()
    pair = (
        await db.execute(
            select(Order, DispatchJob)
            .join(DispatchJob)
            .where(DispatchJob.due <= now)
            .order_by(DispatchJob.due)
            .limit(1)
            .with_for_update(of=Order, skip_locked=True)
        )
    ).first()
    if not pair:
        return False
    o, job = pair
    if o.status != "READY" or o.payment_status != "PAID" or o.rider_id:
        await db.delete(job)
        return True
    offers = (
        await db.scalars(select(DispatchOffer).where(DispatchOffer.order_id == o.id))
    ).all()
    for f in offers:
        if f.status == "PENDING":
            if f.expires_at > now:
                job.due = f.expires_at
                return True
            f.status = "EXPIRED"
    await db.flush()
    recent = {f.rider_id for f in offers if f.expires_at > now - timedelta(seconds=30)}
    geo = await redis_client.geosearch(
        "riders:geo",
        longitude=o.pickup_lng,
        latitude=o.pickup_lat,
        radius=50,
        unit="km",
        sort="ASC",
        withdist=True,
    )
    beats = (
        await redis_client.zmscore("riders:heartbeat", [x[0] for x in geo])
        if geo
        else []
    )
    nearby = [
        (r, d)
        for (r, d), b in zip(geo, beats)
        if b and b > time.time() - 60 and r not in recent
    ]
    job.due = now + timedelta(seconds=2)
    if not nearby:
        job.due = now + timedelta(seconds=15)
        return True
    ids = [r for r, _ in nearby]
    reserved = (
        select(DispatchOffer.rider_id, func.count().label("n"))
        .where(
            DispatchOffer.status == "PENDING",
            DispatchOffer.expires_at > now,
            DispatchOffer.rider_id.in_(ids),
        )
        .group_by(DispatchOffer.rider_id)
        .subquery()
    )
    rows = await db.execute(
        select(
            Actor.id,
            Actor.capacity - Actor.active_orders - func.coalesce(reserved.c.n, 0),
        )
        .outerjoin(reserved, reserved.c.rider_id == Actor.id)
        .where(Actor.id.in_(ids), Actor.role == "rider")
    )
    slots = dict(rows.all())
    supply = sum(max(0, slots.get(r, 0)) for r, d in nearby if d <= 10)
    demand = await db.scalar(
        select(func.count())
        .select_from(DispatchJob)
        .join(Order)
        .where(
            DispatchJob.due <= now + timedelta(seconds=2),
            func.abs(Order.pickup_lat - o.pickup_lat) < 0.09,
            func.abs(Order.pickup_lng - o.pickup_lng) < 0.11,
        )
    )
    o.surge_multiplier = 1.5 if demand > 2 * supply else 1.25 if demand > supply else 1
    radius = 10 * o.surge_multiplier
    if (now - o.updated_at).total_seconds() >= 5 and not any(
        d <= radius and slots.get(r, 0) > 0 for r, d in nearby
    ):
        radius = 50
    # Surge expands the eligible radius. GEO distance breaks ties within a round.
    attempts = prioritize(nearby, offers)
    if attempts:
        radius = 50
    for rid, d in nearby:
        if d > radius or slots.get(rid, 0) <= 0:
            continue
        rider = await db.scalar(
            select(Actor).where(Actor.id == rid).with_for_update(skip_locked=True)
        )
        if not rider:
            # Do not skip a locked first choice in favour of a repeat.
            if attempts and not attempts[rid]:
                job.due = now + timedelta(milliseconds=150)
                return True
            continue
        held = await db.scalar(
            select(func.count())
            .select_from(DispatchOffer)
            .where(
                DispatchOffer.rider_id == rid,
                DispatchOffer.status == "PENDING",
                DispatchOffer.expires_at > utcnow(),
            )
        )
        if rider.active_orders + held >= rider.capacity:
            continue
        expiry = utcnow() + timedelta(seconds=30)
        db.add(
            DispatchOffer(
                order_id=o.id, rider_id=rid, status="PENDING", expires_at=expiry
            )
        )
        job.due = expiry
        break
    return True


_signal = asyncio.Event()


def wake_workers():
    global _signal
    previous, _signal = _signal, asyncio.Event()
    previous.set()


async def dispatch_worker_loop():
    while True:
        try:
            # Capture before checking the queue to avoid losing a concurrent commit.
            signal = _signal
            async with AsyncSessionLocal.begin() as db:
                worked = await process(db)
                if not worked:
                    due = await db.scalar(select(func.min(DispatchJob.due)))
            if not worked:
                delay = max(0.2, (due - utcnow()).total_seconds()) if due else 300
                try:
                    await asyncio.wait_for(signal.wait(), min(delay, 300))
                except asyncio.TimeoutError:
                    pass
        except Exception:
            logging.exception("Dispatch rolled back")
            await asyncio.sleep(10)


async def maintain():
    next_recovery = 0
    while True:
        try:
            # Compare and remove atomically so a concurrent fresh ping survives.
            await redis_client.eval(
                """
            local ids=redis.call('ZRANGEBYSCORE',KEYS[1],'-inf',ARGV[1],'LIMIT',0,500)
            for _,id in ipairs(ids) do redis.call('ZREM',KEYS[1],id) redis.call('ZREM',KEYS[2],id) end
            return #ids
            """,
                2,
                "riders:heartbeat",
                "riders:geo",
                time.time() - 60,
            )
            if time.monotonic() < next_recovery:
                await asyncio.sleep(30)
                continue
            async with AsyncSessionLocal.begin() as db:
                result = await db.execute(
                    insert(DispatchJob)
                    .from_select(
                        ["order_id", "due"],
                        select(Order.id, func.now()).where(
                            Order.status == "READY",
                            Order.payment_status == "PAID",
                            Order.rider_id.is_(None),
                        ),
                    )
                    .on_conflict_do_nothing()
                )
            if result.rowcount:
                wake_workers()
            next_recovery = time.monotonic() + 300
        except Exception:
            logging.exception("Dispatch recovery failed")
        await asyncio.sleep(10)
