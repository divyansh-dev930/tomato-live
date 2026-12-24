import asyncio
import logging

import httpx
from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy import func, select

from app.auth import get_current_actor
from app.config import settings
from app.database import AsyncSessionLocal
from app.models import DispatchOffer, utcnow
from app.routers.tracking import snapshot

router = APIRouter(prefix="/api/support", tags=["AI Support"])


class SupportAskRequest(BaseModel):
    order_id: str
    question: str = Field(min_length=1, max_length=1000)


async def get_order_snapshot(oid, actor):
    o, data = await snapshot(oid, actor)
    return o, dict(
        status=o.status,
        payment_status=o.payment_status,
        assigned=bool(o.rider_id),
        eta_minutes=data["eta_minutes"],
    )


async def get_dispatch_and_eta(oid, actor, current=None):
    o, data = current or await get_order_snapshot(oid, actor)
    async with AsyncSessionLocal() as db:
        expired = await db.scalar(
            select(func.count())
            .select_from(DispatchOffer)
            .where(DispatchOffer.order_id == oid, DispatchOffer.status == "EXPIRED")
        )
    age = (utcnow() - o.updated_at).total_seconds() / 60
    reason = "NONE"
    if o.status == "PLACED":
        reason = "PAYMENT_PENDING"
    elif o.status == "ACCEPTED" and age > 15:
        reason = "KITCHEN_DELAY"
    elif o.status == "READY" and not o.rider_id and (expired or age > 5):
        reason = "NO_RIDER_AVAILABLE"
    elif (
        o.status in ("READY", "PICKED_UP")
        and o.rider_id
        and data["eta_minutes"] is None
    ):
        reason = "LOCATION_STALE"
    elif o.status == "PICKED_UP" and age > 25:
        reason = "RIDER_EN_ROUTE_DELAY"
    return dict(**data, expired_offers=expired, delay_reason=reason)


async def choose_tool(question):
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{settings.GEMINI_MODEL}:generateContent"
    body = {
        "contents": [{"role": "user", "parts": [{"text": question}]}],
        "tools": [
            {
                "functionDeclarations": [
                    {
                        "name": "get_order_snapshot",
                        "description": "Where is my order? Current status and ETA.",
                    },
                    {
                        "name": "get_dispatch_and_eta",
                        "description": "Why is it late? Dispatch attempts and delay.",
                    },
                ]
            }
        ],
        "toolConfig": {"functionCallingConfig": {"mode": "ANY"}},
    }
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.post(
            url, json=body, headers={"x-goog-api-key": settings.GEMINI_API_KEY}
        )
        resp.raise_for_status()
        return next(
            p["functionCall"]["name"]
            for p in resp.json()["candidates"][0]["content"]["parts"]
            if "functionCall" in p
        )


@router.post("/ask")
async def ask_support(req: SupportAskRequest, actor=Depends(get_current_actor)):
    await snapshot(req.order_id, actor)
    tool = "fallback"
    if not settings.GEMINI_API_KEY.strip():
        logging.warning("Gemini missing GEMINI_API_KEY")
    else:
        try:
            name = await asyncio.wait_for(choose_tool(req.question), 18)
            if name in ("get_order_snapshot", "get_dispatch_and_eta"):
                tool = name
            else:
                logging.warning("Gemini unexpected tool")
        except httpx.HTTPStatusError as exc:
            logging.warning("Gemini HTTP %s model=%s", exc.response.status_code, settings.GEMINI_MODEL)
        except Exception as exc:
            logging.warning("Support fallback %s", type(exc).__name__)
    current = (
        await get_order_snapshot(req.order_id, actor)
        if tool == "get_order_snapshot"
        else None
    )
    data = await get_dispatch_and_eta(req.order_id, actor, current)
    reason = {
        "NONE": "No delay is confirmed.",
        "PAYMENT_PENDING": "Payment has not cleared.",
        "KITCHEN_DELAY": "The restaurant is still preparing your order.",
        "NO_RIDER_AVAILABLE": "We are still looking for a rider.",
        "LOCATION_STALE": "The rider's last location has expired.",
        "RIDER_EN_ROUTE_DELAY": "The delivery leg is taking longer than expected.",
    }
    status = {
        "PLACED": "We received your order.",
        "ACCEPTED": "The restaurant has accepted your order.",
        "READY": "Your order is ready for pickup.",
        "PICKED_UP": "Your rider has picked up your order.",
        "DELIVERED": "Your order has been delivered.",
        "CANCELLED": "Your order was cancelled.",
    }
    answer = status[data["status"]]
    if data["eta_minutes"] is not None:
        answer += f" Estimated arrival in {data['eta_minutes']} minutes."
    if tool != "get_order_snapshot" or data["delay_reason"] != "NONE":
        answer += " " + reason[data["delay_reason"]]
    return dict(order_id=req.order_id, **data, answer=answer, tool_used=tool)
