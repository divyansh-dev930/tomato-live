import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import delete

from app.database import AsyncSessionLocal, engine, redis_client
from app.errors import AppError
from app.models import Actor, DispatchOffer, Order
from app.routers.riders import accept_dispatch_offer


def _build(model_cls, **kwargs):
    data = {}
    for col in model_cls.__table__.columns:
        if col.name in kwargs:
            data[col.name] = kwargs[col.name]
        elif col.default is None and col.server_default is None and not col.nullable:
            try:
                t = col.type.python_type
            except Exception:
                t = str
            if t is str:
                data[col.name] = f"t-{uuid.uuid4().hex[:8]}"
            elif t is int:
                data[col.name] = 0
            elif t is float:
                data[col.name] = 0.0
            elif t is bool:
                data[col.name] = False
            elif t is dict:
                data[col.name] = {}
            elif t is list:
                data[col.name] = []
            elif t is datetime:
                data[col.name] = datetime.now(timezone.utc)
    return model_cls(**data)


def _err_code(exc):
    return getattr(exc, "code", getattr(exc, "error_code", None))


async def _seed(actors, orders, offers):
    import time

    await redis_client.zadd(
        "riders:heartbeat", {a.id: time.time() for a in actors if a.role == "rider"}
    )
    async with AsyncSessionLocal() as db:
        db.add_all(actors)
        await db.flush()
        db.add_all(orders)
        await db.flush()
        db.add_all(offers)
        await db.commit()


async def _cleanup(offer_ids, order_ids, actor_ids):
    async with AsyncSessionLocal() as db:
        if offer_ids:
            await db.execute(
                delete(DispatchOffer).where(DispatchOffer.id.in_(offer_ids))
            )
        if order_ids:
            await db.execute(delete(Order).where(Order.id.in_(order_ids)))
        if actor_ids:
            await db.execute(delete(Actor).where(Actor.id.in_(actor_ids)))
        await db.commit()
    await redis_client.zrem("riders:heartbeat", *actor_ids)
    await redis_client.connection_pool.disconnect()
    await engine.dispose()


@pytest.mark.asyncio
async def test_health_endpoint():
    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:8000", timeout=10.0
    ) as client:
        resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


@pytest.mark.asyncio
async def test_no_double_assignment_race():
    tag = uuid.uuid4().hex[:8]
    c_id, m_id, r1, r2, o_id = (
        f"c-{tag}",
        f"m-{tag}",
        f"r1-{tag}",
        f"r2-{tag}",
        f"o-{tag}",
    )
    of1, of2 = f"of1-{tag}", f"of2-{tag}"
    exp = datetime.now(timezone.utc) + timedelta(seconds=30)
    try:
        await _seed(
            actors=[
                _build(Actor, id=c_id, role="customer", name="Cust"),
                _build(Actor, id=m_id, role="restaurant", name="Rest"),
                _build(
                    Actor, id=r1, role="rider", name="R1", capacity=2, active_orders=0
                ),
                _build(
                    Actor, id=r2, role="rider", name="R2", capacity=2, active_orders=0
                ),
            ],
            orders=[
                _build(
                    Order,
                    id=o_id,
                    customer_id=c_id,
                    restaurant_id=m_id,
                    status="READY",
                    payment_status="PAID",
                    total=250.0,
                    surge_multiplier=1.0,
                    pickup_lat=23.2599,
                    pickup_lng=77.4126,
                    drop_lat=23.2650,
                    drop_lng=77.4200,
                ),
            ],
            offers=[
                _build(
                    DispatchOffer,
                    id=of1,
                    order_id=o_id,
                    rider_id=r1,
                    status="PENDING",
                    expires_at=exp,
                ),
                _build(
                    DispatchOffer,
                    id=of2,
                    order_id=o_id,
                    rider_id=r2,
                    status="PENDING",
                    expires_at=exp,
                ),
            ],
        )

        async def try_accept(rid, oid):
            async with AsyncSessionLocal() as db:
                return await accept_dispatch_offer(
                    rid, oid, actor={"id": rid, "role": "rider"}, db=db
                )

        res = await asyncio.gather(
            try_accept(r1, of1), try_accept(r2, of2), return_exceptions=True
        )
        wins = [r for r in res if isinstance(r, dict) and r.get("accepted")]
        fails = [r for r in res if isinstance(r, AppError) and r.status_code == 409]
        assert len(wins) == 1 and len(fails) == 1

        async with AsyncSessionLocal() as db:
            order = await db.get(Order, o_id)
            rider1 = await db.get(Actor, r1)
            rider2 = await db.get(Actor, r2)
            assert order.rider_id in (r1, r2)
            assert (rider1.active_orders + rider2.active_orders) == 1
    finally:
        await _cleanup([of1, of2], [o_id], [c_id, m_id, r1, r2])


@pytest.mark.asyncio
async def test_late_accept_after_timeout():
    tag = uuid.uuid4().hex[:8]
    c_id, m_id, r_id, o_id, of_id = (
        f"c-{tag}",
        f"m-{tag}",
        f"r-{tag}",
        f"o-{tag}",
        f"of-{tag}",
    )
    past = datetime.now(timezone.utc) - timedelta(seconds=5)
    try:
        await _seed(
            actors=[
                _build(Actor, id=c_id, role="customer", name="Cust"),
                _build(Actor, id=m_id, role="restaurant", name="Rest"),
                _build(
                    Actor, id=r_id, role="rider", name="R1", capacity=2, active_orders=0
                ),
            ],
            orders=[
                _build(
                    Order,
                    id=o_id,
                    customer_id=c_id,
                    restaurant_id=m_id,
                    status="READY",
                    payment_status="PAID",
                    total=180.0,
                    surge_multiplier=1.0,
                    pickup_lat=23.2599,
                    pickup_lng=77.4126,
                    drop_lat=23.2650,
                    drop_lng=77.4200,
                ),
            ],
            offers=[
                _build(
                    DispatchOffer,
                    id=of_id,
                    order_id=o_id,
                    rider_id=r_id,
                    status="PENDING",
                    expires_at=past,
                ),
            ],
        )

        async with AsyncSessionLocal() as db:
            with pytest.raises(AppError) as exc:
                await accept_dispatch_offer(
                    r_id, of_id, actor={"id": r_id, "role": "rider"}, db=db
                )
            assert exc.value.status_code == 410
            assert _err_code(exc.value) == "OFFER_EXPIRED"
    finally:
        await _cleanup([of_id], [o_id], [c_id, m_id, r_id])


@pytest.mark.asyncio
async def test_rider_capacity_race():
    tag = uuid.uuid4().hex[:8]
    c_id, m_id, r_id = f"c-{tag}", f"m-{tag}", f"r-{tag}"
    o1, o2, of1, of2 = f"o1-{tag}", f"o2-{tag}", f"of1-{tag}", f"of2-{tag}"
    exp = datetime.now(timezone.utc) + timedelta(seconds=30)
    try:
        await _seed(
            actors=[
                _build(Actor, id=c_id, role="customer", name="Cust"),
                _build(Actor, id=m_id, role="restaurant", name="Rest"),
                _build(
                    Actor, id=r_id, role="rider", name="R1", capacity=1, active_orders=0
                ),
            ],
            orders=[
                _build(
                    Order,
                    id=o1,
                    customer_id=c_id,
                    restaurant_id=m_id,
                    status="READY",
                    payment_status="PAID",
                    total=150.0,
                    surge_multiplier=1.0,
                    pickup_lat=23.2599,
                    pickup_lng=77.4126,
                    drop_lat=23.2650,
                    drop_lng=77.4200,
                ),
                _build(
                    Order,
                    id=o2,
                    customer_id=c_id,
                    restaurant_id=m_id,
                    status="READY",
                    payment_status="PAID",
                    total=200.0,
                    surge_multiplier=1.0,
                    pickup_lat=23.2599,
                    pickup_lng=77.4126,
                    drop_lat=23.2660,
                    drop_lng=77.4210,
                ),
            ],
            offers=[
                _build(
                    DispatchOffer,
                    id=of1,
                    order_id=o1,
                    rider_id=r_id,
                    status="PENDING",
                    expires_at=exp,
                ),
                _build(
                    DispatchOffer,
                    id=of2,
                    order_id=o2,
                    rider_id=r_id,
                    status="PENDING",
                    expires_at=exp,
                ),
            ],
        )

        async def try_accept(oid):
            async with AsyncSessionLocal() as db:
                return await accept_dispatch_offer(
                    r_id, oid, actor={"id": r_id, "role": "rider"}, db=db
                )

        res = await asyncio.gather(
            try_accept(of1), try_accept(of2), return_exceptions=True
        )
        wins = [r for r in res if isinstance(r, dict) and r.get("accepted")]
        cap_errs = [
            r
            for r in res
            if isinstance(r, AppError) and _err_code(r) == "RIDER_AT_CAPACITY"
        ]
        assert len(wins) == 1 and len(cap_errs) == 1
    finally:
        await _cleanup([of1, of2], [o1, o2], [c_id, m_id, r_id])
