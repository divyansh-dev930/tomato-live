from decimal import Decimal, ROUND_HALF_UP
from app.services.dispatch_worker import wake_workers
import hashlib
import json
from typing import Annotated

from fastapi import APIRouter, Depends, Header
from pydantic import BaseModel, Field
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert

from app.auth import get_current_actor, require_roles
from app.common import authorize, publish
from app.database import get_db
from app.errors import AppError
from app.models import Actor, DispatchJob, DispatchOffer, Order, Receipt

router = APIRouter(prefix="/api/orders", tags=["Orders"])


class Item(BaseModel):
    model_config = {"extra": "allow"}
    price: float = Field(ge=0, allow_inf_nan=False)
    qty: int = Field(1, gt=0, le=10000)


Lat = Annotated[float, Field(ge=-85.051128, le=85.051128)]
Lng = Annotated[float, Field(ge=-180, le=180)]


class CreateOrderRequest(BaseModel):
    restaurant_id: str = Field(min_length=1)
    items: list[Item] = Field(default_factory=list, max_length=500)
    total: float | None = Field(None, gt=0, allow_inf_nan=False)
    pickup_lat: Lat | None = None
    pickup_lng: Lng | None = None
    drop_lat: Lat | None = None
    drop_lng: Lng | None = None


class UpdateStatusRequest(BaseModel):
    status: str


def serialize_order(o):
    return {
        c.name: (
            getattr(o, c.name).isoformat()
            if c.name.endswith("_at")
            else getattr(o, c.name)
        )
        for c in Order.__table__.columns
    }


@router.post("", status_code=201)
async def create_order(
    req: CreateOrderRequest,
    idempotency_key: str = Header(
        alias="Idempotency-Key", min_length=1, max_length=255
    ),
    actor=Depends(require_roles("customer")),
    db=Depends(get_db),
):
    key = idempotency_key.strip()
    if not key:
        raise AppError(422, "EMPTY_KEY", "Provide a key")
    uid = actor["id"]
    fp = hashlib.sha256(
        json.dumps(req.model_dump(), sort_keys=True).encode()
    ).hexdigest()
    claimed = await db.scalar(
        insert(Receipt)
        .values(actor=uid, key=key, fingerprint=fp, response={})
        .on_conflict_do_nothing()
        .returning(Receipt.key)
    )
    if not claimed:
        old = await db.get(Receipt, (uid, key))
        if old.fingerprint != fp:
            raise AppError(409, "KEY_CONFLICT", "Payload changed")
        return old.response
    rest = await db.get(Actor, req.restaurant_id)
    cust = await db.get(Actor, uid)
    if not rest or rest.role != "restaurant":
        raise AppError(404, "RESTAURANT_NOT_FOUND", "Unknown restaurant")
    if not cust:
        raise AppError(403, "FORBIDDEN", "Unknown customer")
    amount = Decimal(str(req.total or 0))
    if req.items:
        computed = sum(Decimal(str(i.price)) * i.qty for i in req.items)
        if computed > 10**10:
            raise AppError(422, "INVALID_TOTAL", "Order exceeds limit")
        computed = computed.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if req.total is not None and computed != amount:
            raise AppError(422, "TOTAL_MISMATCH", "Total must match priced items")
        amount = computed
    total = round(float(amount), 2)
    if not 0 < total <= 1e10:
        raise AppError(422, "INVALID_TOTAL", "Supply positive total or priced items")
    fields = req.model_dump(exclude_none=True)
    for prefix, row in [("pickup", rest), ("drop", cust)]:
        for attr in ["lat", "lng"]:
            fields.setdefault(prefix + "_" + attr, getattr(row, attr))
    fields["total"] = total
    o = Order(customer_id=uid, **fields)
    db.add(o)
    await db.flush()
    body = serialize_order(o)
    await db.execute(
        update(Receipt)
        .where(Receipt.actor == uid, Receipt.key == key)
        .values(response=body)
    )
    await db.commit()
    return body


@router.get("/{order_id}")
async def get_order(
    order_id: str, actor=Depends(get_current_actor), db=Depends(get_db)
):
    o = await db.get(Order, order_id)
    if not o:
        raise AppError(404, "ORDER_NOT_FOUND", "Unknown order")
    authorize(actor, o)
    return serialize_order(o)


LEGAL = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
}


@router.post("/{order_id}/status")
async def update_order_status(
    order_id: str,
    req: UpdateStatusRequest,
    actor=Depends(get_current_actor),
    db=Depends(get_db),
):
    o = await db.get(Order, order_id, with_for_update=True)
    if not o:
        raise AppError(404, "ORDER_NOT_FOUND", "Unknown order")
    authorize(actor, o)
    target = req.status.upper()
    roles = {
        "ACCEPTED": ["restaurant"],
        "READY": ["restaurant"],
        "CANCELLED": ["customer", "restaurant"],
        "PICKED_UP": ["rider"],
        "DELIVERED": ["rider"],
    }
    if actor["role"] != "admin" and actor["role"] not in roles.get(target, []):
        raise AppError(403, "FORBIDDEN", "Role cannot perform transition")
    if (
        actor["role"] == "restaurant"
        and target == o.status == "ACCEPTED"
        and o.payment_status == "PAID"
    ):
        return serialize_order(o)
    if actor["role"] == "customer" and target == "CANCELLED" and o.status == "READY":
        raise AppError(
            409, "ILLEGAL_TRANSITION", "Customer cancellation closed at READY"
        )
    if target not in LEGAL.get(o.status, set()):
        raise AppError(409, "ILLEGAL_TRANSITION", "Illegal transition")
    if target != "CANCELLED" and o.payment_status != "PAID":
        raise AppError(409, "PAYMENT_REQUIRED", "Payment required")
    if target in {"PICKED_UP", "DELIVERED"} and not o.rider_id:
        raise AppError(409, "UNASSIGNED", "Rider required")
    o.status = target
    if target == "READY":
        db.add(DispatchJob(order_id=o.id))
    if target in {"CANCELLED", "DELIVERED"}:
        job = await db.get(DispatchJob, o.id)
        if job:
            await db.delete(job)
        await db.execute(
            update(DispatchOffer)
            .where(DispatchOffer.order_id == o.id, DispatchOffer.status == "PENDING")
            .values(status="EXPIRED")
        )
        if o.rider_id:
            rider = await db.get(Actor, o.rider_id, with_for_update=True)
            rider.active_orders = max(0, rider.active_orders - 1)
    await db.commit()
    if target == "READY":
        wake_workers()
    await publish(o.id, type="status_update", status=target, rider_id=o.rider_id)
    return serialize_order(o)
