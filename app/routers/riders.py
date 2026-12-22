import math
import time
import json
from datetime import datetime, timezone
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db, redis_client
from app.models import Actor, Order, DispatchOffer
from app.auth import require_roles
from app.errors import AppError

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])

def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    R = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat / 2) ** 2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlng / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))

def calculate_eta_minutes(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    road_km = haversine_km(lat1, lng1, lat2, lng2) * 1.35
    return round(max(1.0, (road_km / 25.0) * 60.0), 1)

class LocationPing(BaseModel):
    lat: float
    lng: float

@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    ping: LocationPing,
    actor: dict = Depends(require_roles("rider")),
    db: AsyncSession = Depends(get_db),
):
    if actor["role"] == "rider" and actor["id"] != rider_id:
        raise AppError(403, "FORBIDDEN", "Cannot update another rider's location")

    now = time.time()
    # High-frequency write goes ONLY to Redis (never hammering Postgres per 5s ping)
    pipe = redis_client.pipeline()
    pipe.geoadd("riders:geo", (ping.lng, ping.lat, rider_id))
    pipe.zadd("riders:heartbeat", {rider_id: now})
    pipe.hset(f"rider:meta:{rider_id}", mapping={"lat": ping.lat, "lng": ping.lng, "updated_at": now})
    await pipe.execute()

    # Publish live location + updated ETA to all active orders for this rider
    res = await db.execute(
        select(Order).where(Order.rider_id == rider_id, Order.status.in_(["READY", "PICKED_UP"]))
    )
    active_orders = res.scalars().all()
    for order in active_orders:
        target_lat = order.pickup_lat if order.status == "READY" else order.drop_lat
        target_lng = order.pickup_lng if order.status == "READY" else order.drop_lng
        eta_min = calculate_eta_minutes(ping.lat, ping.lng, target_lat, target_lng)
        await redis_client.publish(f"order:track:{order.id}", json.dumps({
            "type": "location_update",
            "order_id": order.id,
            "rider_id": rider_id,
            "status": order.status,
            "lat": ping.lat,
            "lng": ping.lng,
            "eta_minutes": eta_min,
            "timestamp": now,
        }))

    return {"status": "ok", "rider_id": rider_id, "lat": ping.lat, "lng": ping.lng, "updated_at": now}

@router.get("/{rider_id}/offers")
async def get_rider_offers(
    rider_id: str,
    actor: dict = Depends(require_roles("rider")),
    db: AsyncSession = Depends(get_db),
):
    now = datetime.now(timezone.utc)
    res = await db.execute(
        select(DispatchOffer).where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == "PENDING",
            DispatchOffer.expires_at > now,
        )
    )
    offers = res.scalars().all()
    return {"offers": [{"offer_id": o.id, "order_id": o.order_id} for o in offers]}

@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_dispatch_offer(
    rider_id: str,
    offer_id: str,
    actor: dict = Depends(require_roles("rider")),
    db: AsyncSession = Depends(get_db),
):
    if actor["role"] == "rider" and actor["id"] != rider_id:
        raise AppError(403, "FORBIDDEN", "Cannot accept offer for another rider")

    now = datetime.now(timezone.utc)

    # Lock offer row first
    offer_res = await db.execute(select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update())
    offer = offer_res.scalar_one_or_none()
    if not offer or offer.rider_id != rider_id:
        raise AppError(404, "OFFER_NOT_FOUND", "Dispatch offer not found")

    if offer.status != "PENDING":
        raise AppError(409, "OFFER_NOT_PENDING", f"Offer is already {offer.status}")

    if offer.expires_at <= now:
        offer.status = "EXPIRED"
        await db.commit()
        raise AppError(410, "OFFER_EXPIRED", "Offer timed out after 30 seconds")

    # Lock Order and Rider rows atomically to prevent double assignment & capacity overflow
    order_res = await db.execute(select(Order).where(Order.id == offer.order_id).with_for_update())
    order = order_res.scalar_one_or_none()
    if not order:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    if order.rider_id is not None:
        offer.status = "EXPIRED"
        await db.commit()
        raise AppError(409, "ORDER_ALREADY_ASSIGNED", "Order already assigned to another rider")

    rider_res = await db.execute(select(Actor).where(Actor.id == rider_id).with_for_update())
    rider = rider_res.scalar_one_or_none()
    if not rider or rider.active_orders >= rider.capacity:
        raise AppError(409, "RIDER_AT_CAPACITY", "Rider has reached maximum order capacity")

    # Bonus: 2-order route batching check
    existing_res = await db.execute(
        select(Order).where(Order.rider_id == rider_id, Order.status.in_(["READY", "PICKED_UP"]))
    )
    existing_orders = existing_res.scalars().all()
    if existing_orders:
        batch_id = existing_orders[0].batch_id or f"batch-{existing_orders[0].id[:8]}"
        existing_orders[0].batch_id = batch_id
        order.batch_id = batch_id

    # Commit atomic assignment
    offer.status = "ACCEPTED"
    order.rider_id = rider_id
    rider.active_orders += 1

    # Expire any other pending offers for this order
    other_res = await db.execute(
        select(DispatchOffer).where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.id != offer.id,
            DispatchOffer.status == "PENDING",
        )
    )
    for other in other_res.scalars().all():
        other.status = "EXPIRED"

    await db.commit()

    await redis_client.publish(f"order:track:{order.id}", json.dumps({
        "type": "rider_assigned",
        "order_id": order.id,
        "rider_id": rider_id,
        "status": order.status,
        "batch_id": order.batch_id,
    }))

    return {"accepted": True, "offer_id": offer.id, "order_id": order.id, "rider_id": rider_id, "batch_id": order.batch_id}
