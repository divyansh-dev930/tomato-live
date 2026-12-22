import hmac
import hashlib
import time
import json
from fastapi import APIRouter, Request, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.config import settings
from app.database import get_db, redis_client
from app.models import Order, WebhookEvent
from app.errors import AppError

router = APIRouter(prefix="/api/payments", tags=["Payments"])

def verify_signature(raw_body: bytes, sig_header: str, secret: str) -> None:
    if not sig_header:
        raise AppError(401, "MISSING_SIGNATURE", "Missing X-Signature header")
    parts = {}
    for item in sig_header.split(","):
        if "=" in item:
            k, v = item.strip().split("=", 1)
            parts[k] = v
    ts_str = parts.get("t")
    v1 = parts.get("v1")
    if not ts_str or not v1:
        raise AppError(401, "INVALID_SIGNATURE_FORMAT", "Expected t=<ts>,v1=<hex>")
    try:
        ts = int(ts_str)
    except ValueError:
        raise AppError(401, "INVALID_TIMESTAMP", "Invalid timestamp in signature")
    if abs(int(time.time()) - ts) > 300:
        raise AppError(401, "EXPIRED_SIGNATURE", "Webhook timestamp outside 5-minute tolerance")

    signed_payload = f"{ts_str}.".encode("utf-8") + raw_body
    expected = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, v1):
        raise AppError(401, "INVALID_SIGNATURE", "HMAC-SHA256 signature verification failed")

@router.post("/webhook")
async def payment_webhook(request: Request, db: AsyncSession = Depends(get_db)):
    raw_body = await request.body()
    sig_header = request.headers.get("X-Signature", "")
    verify_signature(raw_body, sig_header, settings.WEBHOOK_SECRET)

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        raise AppError(400, "INVALID_JSON", "Malformed JSON body")

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data", {})
    order_id = data.get("order_id")

    if not event_id or not event_type or not order_id:
        raise AppError(400, "INVALID_PAYLOAD", "Missing id, type, or data.order_id")

    # Idempotency / Replay protection
    existing = await db.get(WebhookEvent, event_id)
    if existing:
        raise AppError(409, "DUPLICATE_WEBHOOK", f"Event {event_id} already processed")

    db.add(WebhookEvent(event_id=event_id, event_type=event_type))

    if event_type == "payment.succeeded":
        res = await db.execute(select(Order).where(Order.id == order_id).with_for_update())
        order = res.scalar_one_or_none()
        if not order:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
        order.payment_status = "PAID"
        if order.status == "PLACED":
            order.status = "ACCEPTED"

    await db.commit()
    await redis_client.publish(f"order:track:{order_id}", json.dumps({
        "type": "payment_succeeded",
        "order_id": order_id,
        "status": "ACCEPTED",
    }))
    return {"received": True, "event_id": event_id}
