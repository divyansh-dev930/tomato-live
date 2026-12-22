import asyncio
import json
from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db, redis_client
from app.models import Order
from app.auth import get_current_actor
from app.errors import AppError
from app.routers.riders import calculate_eta_minutes

router = APIRouter(prefix="/api/orders", tags=["Realtime Tracking"])

@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    actor: dict = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
):
    order = await db.get(Order, order_id)
    if not order:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    async def event_stream():
        # Send immediate initial snapshot with ETA
        eta = None
        rider_loc = None
        if order.rider_id:
            meta = await redis_client.hgetall(f"rider:meta:{order.rider_id}")
            if meta and "lat" in meta and "lng" in meta:
                rlat, rlng = float(meta["lat"]), float(meta["lng"])
                rider_loc = {"lat": rlat, "lng": rlng}
                tlat = order.pickup_lat if order.status == "READY" else order.drop_lat
                tlng = order.pickup_lng if order.status == "READY" else order.drop_lng
                eta = calculate_eta_minutes(rlat, rlng, tlat, tlng)

        snapshot = {
            "type": "snapshot",
            "order_id": order.id,
            "status": order.status,
            "rider_id": order.rider_id,
            "location": rider_loc,
            "eta_minutes": eta,
        }
        yield f"data: {json.dumps(snapshot)}\n\n"

        pubsub = redis_client.pubsub()
        await pubsub.subscribe(f"order:track:{order_id}")
        try:
            while True:
                if await request.is_disconnected():
                    break
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("data"):
                    yield f"data: {msg['data']}\n\n"
                else:
                    await asyncio.sleep(0.2)
        finally:
            await pubsub.unsubscribe(f"order:track:{order_id}")
            await pubsub.close()

    return StreamingResponse(event_stream(), media_type="text/event-stream")
