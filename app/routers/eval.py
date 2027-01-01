import random
import time

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from app.auth import create_token
from app.common import Point
from app.config import settings
from app.services.dispatch_worker import rider_online
from app.database import get_db, redis_client
from app.errors import AppError
from app.models import Actor

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])


class EvalActorsRequest(BaseModel):
    riders: int = Field(5, ge=0, le=500)
    restaurants: int = Field(2, ge=0, le=500)
    customers: int = Field(2, ge=0, le=500)
    near: Point
    rider_capacity: int = Field(2, ge=1, le=100)


@router.post("/actors")
async def create_eval_actors(req: EvalActorsRequest, db=Depends(get_db)):
    if not settings.ENABLE_EVAL_HOOKS:
        raise AppError(403, "EVAL_DISABLED", "Disabled")
    groups = {}
    for role in ["rider", "restaurant", "customer"]:
        rows = [
            Actor(
                role=role,
                name=f"{role}-{i}",
                lat=max(-85.05, min(85.05, req.near.lat + random.uniform(-0.01, 0.01))),
                lng=(req.near.lng + random.uniform(-0.01, 0.01) + 180) % 360 - 180,
                capacity=req.rider_capacity,
            )
            for i in range(getattr(req, role + "s"))
        ]
        groups[role + "s"] = rows
        db.add_all(rows)
    await db.commit()
    pipe = redis_client.pipeline()
    now = time.time()
    for r in groups["riders"]:
        pipe.geoadd("riders:geo", (r.lng, r.lat, r.id))
        pipe.zadd("riders:heartbeat", {r.id: now})
        pipe.hset(
            "rider:meta:" + r.id, mapping=dict(lat=r.lat, lng=r.lng, updated_at=now)
        )
        pipe.expire("rider:meta:" + r.id, 60)
    await pipe.execute()
    if groups["riders"]:
        rider_online()
    return {
        k: [
            dict(
                id=r.id,
                token=create_token(r.id, r.role),
                **({"capacity": r.capacity} if r.role == "rider" else {}),
            )
            for r in rows
        ]
        for k, rows in groups.items()
    }
