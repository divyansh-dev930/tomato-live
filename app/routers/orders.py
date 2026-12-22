import json
from typing import Optional, List, Any
from fastapi import APIRouter, Depends, Header
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db, redis_client
from app.models import Order, Actor, IdempotencyKey
from app.auth import get_current_actor, require_roles
from app.errors import AppError

router = APIRouter(prefix="/api/orders", tags=["Orders"])

LEGAL_TRANSITIONS = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

class CreateOrderRequest(BaseModel):
    restaurant_id: str
    items: List[Any] = Field(default_factory=list)
    total: Optional[float] = None
    pickup_lat: Optional[float] = None
    pickup_lng: Optional[float] = None
    drop_lat: Optional[float] = None
    drop_lng: Optional[float] = None

class UpdateStatusRequest(BaseModel):
    status: str

def serialize_order(o: Order) -> dict:
    return {
        "id": o.id,
        "customer_id": o.customer_id,
        "restaurant_id": o.restaurant_id,
        "rider_id": o.rider_id,
        "status": o.status,
        "payment_status": o.payment_status,
        "total": o.total,
        "items": o.items,
        "pickup_lat": o.pickup_lat,
        "pickup_lng": o.pickup_lng,
        "drop_lat": o.drop_lat,
        "drop_lng": o.drop_lng,
        "surge_multiplier": o.surge_multiplier,
        "batch_id": o.batch_id,
        "created_at": o.created_at.isoformat() if o.created_at else None,
        "updated_at": o.updated_at.isoformat() if o.updated_at else None,
    }

@router.post("", status_code=201)
async def create_order(
    req: CreateOrderRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    actor: dict = Depends(require_roles("customer")),
    db: AsyncSession = Depends(get_db),
):
    if idempotency_key:
        existing = await db.get(IdempotencyKey, idempotency_key)
        if existing:
            return JSONResponse(status_code=existing.response_status, content=existing.response_body)

    restaurant = await db.get(Actor, req.restaurant_id)
    if not restaurant or restaurant.role != "restaurant":
        raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")

    customer = await db.get(Actor, actor["id"])

    # Surge-aware multiplier (Bonus): based on dispatch queue depth
    q_len = await redis_client.llen("dispatch:queue")
    surge = 1.0 if q_len < 10 else (1.25 if q_len < 25 else 1.5)

    base_total = req.total if req.total is not None else sum(
        (i.get("price", 0) * i.get("qty", 1)) if isinstance(i, dict) else 0 for i in req.items
    )
    if base_total <= 0:
        base_total = 250.0
    final_total = round(base_total * surge, 2)

    order = Order(
        customer_id=actor["id"],
        restaurant_id=req.restaurant_id,
        status="PLACED",
        payment_status="PENDING",
        total=final_total,
        items=req.items,
        pickup_lat=req.pickup_lat if req.pickup_lat is not None else restaurant.lat,
        pickup_lng=req.pickup_lng if req.pickup_lng is not None else restaurant.lng,
        drop_lat=req.drop_lat if req.drop_lat is not None else (customer.lat if customer else restaurant.lat + 0.01),
        drop_lng=req.drop_lng if req.drop_lng is not None else (customer.lng if customer else restaurant.lng + 0.01),
        surge_multiplier=surge,
    )
    db.add(order)
    await db.flush()

    body = serialize_order(order)
    if idempotency_key:
        db.add(IdempotencyKey(key=idempotency_key, actor_id=actor["id"], response_status=201, response_body=body))

    await db.commit()
    return JSONResponse(status_code=201, content=body)

@router.get("/{order_id}")
async def get_order(order_id: str, actor: dict = Depends(get_current_actor), db: AsyncSession = Depends(get_db)):
    order = await db.get(Order, order_id)
    if not order:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    return serialize_order(order)

@router.post("/{order_id}/status")
async def update_order_status(
    order_id: str,
    req: UpdateStatusRequest,
    actor: dict = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
):
    target = req.status.upper()
    result = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    order = result.scalar_one_or_none()
    if not order:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    if target not in LEGAL_TRANSITIONS.get(order.status, set()):
        raise AppError(409, "ILLEGAL_TRANSITION", f"Cannot transition from {order.status} to {target}")

    if target == "ACCEPTED" and order.payment_status != "PAID":
        raise AppError(409, "PAYMENT_REQUIRED", "Order can only be accepted after payment succeeds")

    if target in {"ACCEPTED", "READY"} and actor["role"] not in {"restaurant", "admin"}:
        raise AppError(403, "FORBIDDEN", "Only restaurant or admin can mark order ACCEPTED/READY")

    if target in {"PICKED_UP", "DELIVERED"} and actor["role"] not in {"rider", "admin"}:
        raise AppError(403, "FORBIDDEN", "Only rider or admin can mark order PICKED_UP/DELIVERED")

    if target == "CANCELLED" and order.status in {"PICKED_UP", "DELIVERED"}:
        raise AppError(409, "CANNOT_CANCEL", "Order cannot be cancelled after pickup")

    order.status = target

    if target in {"DELIVERED", "CANCELLED"} and order.rider_id:
        rider_res = await db.execute(select(Actor).where(Actor.id == order.rider_id).with_for_update())
        rider = rider_res.scalar_one_or_none()
        if rider and rider.active_orders > 0:
            rider.active_orders -= 1

    await db.commit()
    await db.refresh(order)

    # Publish status update to SSE live tracking channel
    await redis_client.publish(f"order:track:{order.id}", json.dumps({
        "type": "status_update",
        "order_id": order.id,
        "status": order.status,
        "rider_id": order.rider_id,
    }))

    # Async dispatch trigger (NEVER dispatched inside HTTP request)
    if target == "READY":
        await redis_client.rpush("dispatch:queue", order.id)

    return serialize_order(order)
