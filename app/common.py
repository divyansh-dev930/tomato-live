import json
import logging
import math
import time

from pydantic import BaseModel, Field

from app.database import redis_client
from app.errors import AppError


class Point(BaseModel):
    lat: float = Field(ge=-85.051128, le=85.051128)
    lng: float = Field(ge=-180, le=180)


def authorize(actor, o):
    if actor["role"] != "admin" and (actor["role"], actor["id"]) not in {
        ("customer", o.customer_id),
        ("restaurant", o.restaurant_id),
        ("rider", o.rider_id),
    }:
        raise AppError(403, "FORBIDDEN", "Unrelated order")


def distance(a, b):
    lat, lng = map(math.radians, a)
    y, x = map(math.radians, b)
    h = (
        math.sin((lat - y) / 2) ** 2
        + math.cos(lat) * math.cos(y) * math.sin((lng - x) / 2) ** 2
    )
    return 12742 * math.asin(min(1, math.sqrt(h)))


def pickup(o):
    return (o.pickup_lat, o.pickup_lng)


def drop(o):
    return (o.drop_lat, o.drop_lng)


def path(*points):
    return sum(distance(a, b) for a, b in zip(points, points[1:]))


def compatible(a, b):
    # Same pickup corridor, first order delivered first
    p, q, x, y = pickup(a), pickup(b), drop(a), drop(b)
    return (
        a.status == "READY"
        and distance(p, q) <= 1.5
        and distance(x, y) <= 2
        and path(p, q, x) - distance(p, x) <= 1.5
        and path(q, x, y) - distance(q, y) <= 1.5
    )


def eta(pos, o, peer=None):
    points = [pos]
    orders = sorted([o, peer] if peer else [o], key=lambda x: (x.created_at, x.id))
    points.extend(pickup(x) for x in orders if x.status == "READY")
    for x in orders:
        points.append(drop(x))
        if x.id == o.id:
            break
    return round(max(1, path(*points) * 1.35 * 60 / 25), 1)


async def position(rid):
    if not rid:
        return None
    meta = await redis_client.hgetall("rider:meta:" + rid)
    if meta and time.time() - float(meta["updated_at"]) < 60:
        return (float(meta["lat"]), float(meta["lng"]))


async def publish(oid, **data):
    try:
        await redis_client.publish(
            "order:track:" + oid, json.dumps(dict(order_id=oid, **data))
        )
    except Exception:
        logging.exception("Tracking publish failed")
