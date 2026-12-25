import hashlib
import hmac
import json
import time
from decimal import Decimal

from fastapi import APIRouter, Depends, Header, Request
from sqlalchemy.dialects.postgresql import insert

from app.common import publish
from app.config import settings
from app.database import get_db
from app.errors import AppError
from app.models import Order, WebhookEvent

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
    if not ts_str.isascii() or not ts_str.isdecimal():
        raise AppError(401, "INVALID_TIMESTAMP", "Invalid timestamp in signature")
    try:
        ts = int(ts_str)
    except ValueError:
        raise AppError(401, "INVALID_TIMESTAMP", "Invalid timestamp in signature")
    if abs(int(time.time()) - ts) > 300:
        raise AppError(
            401, "EXPIRED_SIGNATURE", "Webhook timestamp outside 5-minute tolerance"
        )

    signed_payload = f"{ts_str}.".encode("utf-8") + raw_body
    expected = hmac.new(
        secret.encode("utf-8"), signed_payload, hashlib.sha256
    ).hexdigest()
    if not v1.isascii() or not hmac.compare_digest(expected, v1):
        raise AppError(
            401, "INVALID_SIGNATURE", "HMAC-SHA256 signature verification failed"
        )


@router.post(
    "/webhook",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": {"type": "object"},
                    "example": {
                        "id": "evt-1",
                        "type": "payment.succeeded",
                        "data": {"order_id": "uuid", "amount": 100},
                    },
                }
            },
        }
    },
)
async def payment_webhook(
    request: Request,
    signature: str = Header("", alias="X-Signature"),
    db=Depends(get_db),
):
    raw = await request.body()
    verify_signature(raw, signature, settings.WEBHOOK_SECRET)
    try:
        payload = json.loads(raw)
        event, kind, data = payload["id"], payload["type"], payload["data"]
        oid, amount = data["order_id"], data["amount"]
        if (
            not all(isinstance(x, str) and 0 < len(x) <= 255 for x in (event, oid))
            or kind != "payment.succeeded"
            or type(amount) not in (float, int)
        ):
            raise ValueError
    except (KeyError, ValueError, TypeError):
        raise AppError(
            400,
            "INVALID_PAYLOAD",
            "Expected payment.succeeded, event id, order id and numeric amount",
        )
    if not await db.scalar(
        insert(WebhookEvent)
        .values(event_id=event, event_type=kind)
        .on_conflict_do_nothing()
        .returning(WebhookEvent.event_id)
    ):
        raise AppError(409, "DUPLICATE_WEBHOOK", "Event processed")
    o = await db.get(Order, oid, with_for_update=True)
    if not o:
        raise AppError(404, "ORDER_NOT_FOUND", "Unknown order")
    if o.status != "PLACED" or o.payment_status != "PENDING":
        raise AppError(409, "INVALID_STATE", "Order cannot be paid")
    if Decimal(str(o.total)) != Decimal(str(amount)):
        raise AppError(422, "AMOUNT_MISMATCH", "Incorrect amount")
    o.status = "ACCEPTED"
    o.payment_status = "PAID"
    await db.commit()
    await publish(oid, type="payment_succeeded", status=o.status)
    return {"received": True, "event_id": event}
