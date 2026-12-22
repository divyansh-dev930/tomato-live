import random
import time
from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession
from app.config import settings
from app.database import get_db, redis_client
from app.models import Actor
from app.auth import create_token
from app.errors import AppError

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])

class NearLocation(BaseModel):
    lat: float
    lng: float

class EvalActorsRequest(BaseModel):
    riders: int = 5
    restaurants: int = 2
    customers: int = 2
    near: NearLocation
    rider_capacity: int = 2

@router.post("/actors")
async def create_eval_actors(req: EvalActorsRequest, db: AsyncSession = Depends(get_db)):
    if not settings.ENABLE_EVAL_HOOKS:
        raise AppError(403, "EVAL_DISABLED", "Eval hooks are disabled")

    riders_out, restaurants_out, customers_out = [], [], []
    now = time.time()

    for i in range(req.riders):
        lat = req.near.lat + random.uniform(-0.01, 0.01)
        lng = req.near.lng + random.uniform(-0.01, 0.01)
        actor = Actor(role="rider", name=f"Rider-{i+1}", lat=lat, lng=lng, capacity=req.rider_capacity, active_orders=0)
        db.add(actor)
        await db.flush()
        await redis_client.geoadd("riders:geo", (lng, lat, actor.id))
        await redis_client.zadd("riders:heartbeat", {actor.id: now})
        await redis_client.hset(f"rider:meta:{actor.id}", mapping={"lat": lat, "lng": lng, "updated_at": now})
        riders_out.append({"id": actor.id, "token": create_token(actor.id, "rider"), "capacity": actor.capacity})

    for i in range(req.restaurants):
        lat = req.near.lat + random.uniform(-0.005, 0.005)
        lng = req.near.lng + random.uniform(-0.005, 0.005)
        actor = Actor(role="restaurant", name=f"Restaurant-{i+1}", lat=lat, lng=lng)
        db.add(actor)
        await db.flush()
        restaurants_out.append({"id": actor.id, "token": create_token(actor.id, "restaurant")})

    for i in range(req.customers):
        lat = req.near.lat + random.uniform(-0.015, 0.015)
        lng = req.near.lng + random.uniform(-0.015, 0.015)
        actor = Actor(role="customer", name=f"Customer-{i+1}", lat=lat, lng=lng)
        db.add(actor)
        await db.flush()
        customers_out.append({"id": actor.id, "token": create_token(actor.id, "customer")})

    await db.commit()
    return {"riders": riders_out, "restaurants": restaurants_out, "customers": customers_out}
