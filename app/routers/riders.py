import logging
import time
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy import select, update

from app.auth import require_roles
from app.common import Point, compatible, eta, publish
from app.services.dispatch_worker import rider_online
from app.database import get_db, redis_client
from app.errors import AppError
from app.models import Actor, DispatchJob, DispatchOffer, Order, utcnow
from app.services.dispatch_worker import schedule, wake_workers

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def owner(rider_id: str, actor=Depends(require_roles("rider"))):
    if actor["role"] != "admin" and actor["id"] != rider_id:
        raise AppError(403, "FORBIDDEN", "Wrong rider")
    return actor


def active(rid):
    return select(Order).where(
        Order.rider_id == rid, Order.status.in_(["READY", "PICKED_UP"])
    )


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str, ping: Point, actor=Depends(owner), db=Depends(get_db)
):
    now = time.time()
    data = dict(lat=ping.lat, lng=ping.lng, updated_at=now)
    key = "dispatch:activity:" + rider_id
    # Keep coordinates, freshness and metadata in the same update order.
    written, activity = await redis_client.eval(
        """
        local prev = redis.call('ZSCORE', KEYS[2], ARGV[1])
        if prev and tonumber(prev) > tonumber(ARGV[2]) then return {0, false} end
        redis.call('GEOADD', KEYS[1], ARGV[3], ARGV[4], ARGV[1])
        redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
        redis.call('HSET', KEYS[3], 'lat', ARGV[4], 'lng', ARGV[3], 'updated_at', ARGV[2])
        redis.call('EXPIRE', KEYS[3], 60)
        return {1, redis.call('GET', KEYS[4])}
        """,
        4,
        "riders:geo",
        "riders:heartbeat",
        "rider:meta:" + rider_id,
        key,
        rider_id,
        now,
        ping.lng,
        ping.lat,
    )
    if not written:
        return dict(status="ok", rider_id=rider_id, **data)
    rider_online()
    orders = [] if activity == "idle" else (await db.scalars(active(rider_id))).all()
    if not orders and activity is None:
        # An assignment committed during the SQL read takes precedence.
        await redis_client.set(key, "idle", ex=15, nx=True)
    for o in orders:
        peer = next(
            (
                x
                for x in orders
                if o.batch_id and x.batch_id == o.batch_id and x.id != o.id
            ),
            None,
        )
        await publish(
            o.id,
            type="location_update",
            status=o.status,
            rider_id=rider_id,
            lat=ping.lat,
            lng=ping.lng,
            eta_minutes=eta((ping.lat, ping.lng), o, peer),
            timestamp=now,
        )
    return dict(status="ok", rider_id=rider_id, **data)


@router.get("/{rider_id}/offers")
async def get_rider_offers(rider_id: str, actor=Depends(owner), db=Depends(get_db)):
    offers = await db.scalars(
        select(DispatchOffer).where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == "PENDING",
            DispatchOffer.expires_at > utcnow(),
        )
    )
    return {"offers": [dict(offer_id=f.id, order_id=f.order_id) for f in offers]}


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_dispatch_offer(
    rider_id: str, offer_id: str, actor=Depends(owner), db=Depends(get_db)
):
    oid = await db.scalar(
        select(DispatchOffer.order_id).where(
            DispatchOffer.id == offer_id, DispatchOffer.rider_id == rider_id
        )
    )
    if not oid:
        raise AppError(404, "OFFER_NOT_FOUND", "Unknown offer")
    # Serialize all changes on the order first, including sibling offers.
    o = await db.get(Order, oid, with_for_update=True)
    f = await db.get(DispatchOffer, offer_id, with_for_update=True)
    if not o or o.status != "READY" or o.rider_id or o.payment_status != "PAID":
        raise AppError(409, "UNAVAILABLE", "Order unavailable")
    if f.status != "PENDING":
        raise AppError(
            410 if f.status == "EXPIRED" else 409, "OFFER_NOT_PENDING", "Inactive offer"
        )
    rider = await db.get(Actor, rider_id, with_for_update=True)
    if f.expires_at <= utcnow():
        f.status = "EXPIRED"
        await schedule(db, oid)
        await db.commit()
        wake_workers()
        raise AppError(410, "OFFER_EXPIRED", "Offer expired")
    if not rider or rider.active_orders >= rider.capacity:
        raise AppError(409, "RIDER_AT_CAPACITY", "Capacity reached")
    hb = await redis_client.zscore("riders:heartbeat", rider_id)
    if not hb or hb <= time.time() - 60:
        raise AppError(409, "OFFLINE", "Refresh location")
    # Skip a busy peer instead of waiting on another transaction holding its order lock.
    peers = (await db.scalars(active(rider_id).with_for_update(skip_locked=True))).all()
    if len(peers) == 1 and not peers[0].batch_id:
        a, b = sorted([peers[0], o], key=lambda x: (x.created_at, x.id))
        if compatible(a, b):
            a.batch_id = b.batch_id = str(uuid.uuid4())
    if f.expires_at <= utcnow():
        raise AppError(410, "OFFER_EXPIRED", "Offer expired")
    f.status = "ACCEPTED"
    o.rider_id = rider_id
    rider.active_orders += 1
    await db.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.order_id == oid,
            DispatchOffer.id != offer_id,
            DispatchOffer.status == "PENDING",
        )
        .values(status="EXPIRED")
    )
    job = await db.get(DispatchJob, oid)
    if job:
        await db.delete(job)
    await db.commit()
    try:
        await redis_client.set("dispatch:activity:" + rider_id, "assigned", ex=30)
    except Exception:
        logging.warning("Activity hint unavailable after assignment")
    await publish(
        oid,
        type="rider_assigned",
        rider_id=rider_id,
        status=o.status,
        batch_id=o.batch_id,
    )
    return dict(
        accepted=True,
        offer_id=offer_id,
        order_id=oid,
        rider_id=rider_id,
        batch_id=o.batch_id,
    )
