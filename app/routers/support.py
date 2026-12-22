from datetime import datetime, timezone
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from google import genai
from google.genai import types
from app.config import settings
from app.database import get_db, redis_client
from app.models import Order, DispatchOffer
from app.auth import get_current_actor
from app.errors import AppError
from app.routers.riders import calculate_eta_minutes

router = APIRouter(prefix="/api/support", tags=["AI Support"])

class SupportAskRequest(BaseModel):
    order_id: str
    question: str

def classify_delay_reason(order: Order, expired_offers: int) -> str:
    age_min = (datetime.now(timezone.utc) - order.created_at).total_seconds() / 60.0
    if order.status == "DELIVERED":
        return "NONE"
    if order.payment_status != "PAID":
        return "PAYMENT_PENDING"
    if order.status == "ACCEPTED" and age_min > 15:
        return "KITCHEN_DELAY"
    if order.status == "READY" and order.rider_id is None and (expired_offers > 0 or age_min > 5):
        return "NO_RIDER_AVAILABLE"
    if order.status == "PICKED_UP" and age_min > 25:
        return "RIDER_EN_ROUTE_DELAY"
    return "NONE"

@router.post("/ask")
async def ask_support(
    req: SupportAskRequest,
    actor: dict = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, req.order_id)
    if not order:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    offers_res = await db.execute(select(DispatchOffer).where(DispatchOffer.order_id == order.id))
    offers = offers_res.scalars().all()
    expired_count = sum(1 for o in offers if o.status == "EXPIRED")

    eta_min = None
    rider_loc = None
    if order.rider_id:
        meta = await redis_client.hgetall(f"rider:meta:{order.rider_id}")
        if meta and "lat" in meta:
            rlat, rlng = float(meta["lat"]), float(meta["lng"])
            rider_loc = {"lat": rlat, "lng": rlng}
            tlat = order.pickup_lat if order.status == "READY" else order.drop_lat
            tlng = order.pickup_lng if order.status == "READY" else order.drop_lng
            eta_min = calculate_eta_minutes(rlat, rlng, tlat, tlng)

    delay_reason = classify_delay_reason(order, expired_count)

    # Real tool functions grounded strictly in DB + Redis state
    def get_order_snapshot() -> dict:
        """Returns the exact live status, payment status, rider assignment, and total of the order."""
        return {
            "order_id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "rider_id": order.rider_id,
            "total": order.total,
            "batch_id": order.batch_id,
        }

    def get_dispatch_and_eta() -> dict:
        """Returns dispatch offer attempts, expired offers, live rider location, ETA, and ops delay reason."""
        return {
            "total_offers": len(offers),
            "expired_offers": expired_count,
            "rider_location": rider_loc,
            "eta_minutes": eta_min,
            "delay_reason": delay_reason,
        }

    answer = None
    if settings.GEMINI_API_KEY:
        try:
            client = genai.Client(api_key=settings.GEMINI_API_KEY)
            prompt = (
                f"You are Tomato Live support. Answer the customer's question using ONLY the tool outputs. "
                f"NEVER invent or guess an order status, ETA, or rider location. "
                f"Customer question: {req.question}"
            )
            resp = client.models.generate_content(
                model="gemini-2.5-flash",
                contents=prompt,
                config=types.GenerateContentConfig(
                    tools=[get_order_snapshot, get_dispatch_and_eta],
                    temperature=0.0,
                ),
            )
            if resp and resp.text:
                answer = resp.text.strip()
        except Exception:
            answer = None

    # Grounded deterministic fallback if LLM is rate-limited or unreachable
    if not answer:
        eta_str = f" Estimated arrival is {eta_min} minutes." if eta_min is not None else ""
        answer = (
            f"Your order {order.id} is currently in status {order.status} "
            f"(payment: {order.payment_status})."
            f"{' A rider is assigned.' if order.rider_id else ' No rider is assigned yet.'}"
            f"{eta_str} Delay classification: {delay_reason}."
        )

    return {
        "order_id": order.id,
        "status": order.status,
        "delay_reason": delay_reason,
        "eta_minutes": eta_min,
        "answer": answer,
    }
