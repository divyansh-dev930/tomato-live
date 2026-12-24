import time
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy import select, update

from app.auth import require_roles
from app.common import Point, compatible, eta, publish
from app.database import get_db, redis_client
from app.errors import AppError
from app.models import Actor, DispatchJob, DispatchOffer, Order, utcnow
from app.services.dispatch_worker import schedule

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
    pipe = redis_client.pipeline()
    pipe.geoadd("riders:geo", (ping.lng, ping.lat, rider_id))
    pipe.zadd("riders:heartbeat", {rider_id: now}, gt=True)
    pipe.hset("rider:meta:" + rider_id, mapping=data)
    pipe.expire("rider:meta:" + rider_id, 60)
    await pipe.execute()
    orders = (await db.scalars(active(rider_id))).all()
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
