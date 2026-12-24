import asyncio
import json

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.auth import get_current_actor
from app.common import authorize, eta, position
from app.database import AsyncSessionLocal, redis_client
from app.errors import AppError
from app.models import Order
from app.routers.riders import active

router = APIRouter(prefix="/api/orders", tags=["Realtime Tracking"])


async def snapshot(order_id, actor):
    async with AsyncSessionLocal() as db:
        o = await db.get(Order, order_id)
        if not o:
            raise AppError(404, "ORDER_NOT_FOUND", "Unknown order")
        authorize(actor, o)
        peer = (
            await db.scalar(
                active(o.rider_id).where(Order.batch_id == o.batch_id, Order.id != o.id)
            )
            if o.batch_id
            else None
        )
    pos = await position(o.rider_id) if o.status in ("READY", "PICKED_UP") else None
    return o, dict(
        type="snapshot",
        order_id=o.id,
        status=o.status,
        rider_id=o.rider_id,
        location=dict(lat=pos[0], lng=pos[1]) if pos else None,
        eta_minutes=eta(pos, o, peer) if pos else None,
    )


@router.get(
    "/{order_id}/track",
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def track_order_sse(
    order_id: str, request: Request, actor=Depends(get_current_actor)
):
    await snapshot(order_id, actor)

    async def stream():
        async with redis_client.pubsub() as sub:
            await sub.subscribe("order:track:" + order_id)
            while not await request.is_disconnected():
                o, data = await snapshot(order_id, actor)
                yield "data: " + json.dumps(data) + "\n\n"
                if o.status in ("CANCELLED", "DELIVERED"):
                    break
                end = asyncio.get_running_loop().time() + 12
                while asyncio.get_running_loop().time() < end:
                    msg = await sub.get_message(
                        ignore_subscribe_messages=True, timeout=1
                    )
                    if msg:
                        yield "data: " + msg["data"] + "\n\n"
                        if json.loads(msg["data"]).get("status") in (
                            "CANCELLED",
                            "DELIVERED",
                        ):
                            return
                yield ": heartbeat\n\n"

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
