import asyncio
import os
import logging
import time
import uuid
from contextlib import asynccontextmanager

import jwt
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.exceptions import HTTPException

from app.config import settings
from app.database import Base, engine, redis_client
from app.errors import AppError, app_error_handler, validation_error_handler
from app.routers import eval as eval_router
from app.routers import orders, payments, riders, support, tracking
from app.services.dispatch_worker import dispatch_worker_loop, maintain


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    tasks = [asyncio.create_task(dispatch_worker_loop()) for _ in range(4)] + [
        asyncio.create_task(maintain())
    ]
    yield
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await redis_client.aclose()
    await engine.dispose()


app = FastAPI(
    title="Tomato Live - Order Dispatch & Realtime Tracking API",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
)


@app.exception_handler(HTTPException)
async def handle_http(request, exc):
    return await app_error_handler(
        request, AppError(exc.status_code, "HTTP_ERROR", str(exc.detail))
    )


@app.exception_handler(Exception)
async def handle_internal(request, exc):
    return await app_error_handler(
        request, AppError(500, "SERVER_ERROR", "Unexpected server error")
    )


app.add_exception_handler(AppError, app_error_handler)
app.add_exception_handler(RequestValidationError, validation_error_handler)


# Bonus: Redis Sliding-Window Rate Limiter Middleware
@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    path = request.url.path
    if not path.startswith("/api/"):
        return await call_next(request)
    who = request.client.host if request.client else "unknown"
    group = "anonymous"
    limit = settings.RATE_LIMIT_PER_MIN
    if path == "/api/payments/webhook":
        group = "payment"
        limit = 1200
    elif path == "/api/eval/actors":
        group = "seed"
        limit = 30
    elif request.headers.get("Authorization", "").lower().startswith("bearer "):
        try:
            claims = jwt.decode(
                request.headers["Authorization"][7:],
                settings.JWT_SECRET,
                algorithms=[settings.JWT_ALGORITHM],
                options={"require": ["sub", "role", "exp"]},
            )
            who = claims["sub"]
            group = (
                "location"
                if path.endswith("/location")
                else "offers"
                if path.endswith("/offers")
                else "orders"
            )
            if group == "location":
                limit = 60
            if group == "orders" and claims["role"] in ("restaurant", "customer"):
                limit = max(limit, 600)
        except jwt.PyJWTError:
            pass
    key = f"ratelimit:{group}:{who}"
    now = time.time()
    window = 60
    try:
        pipe = redis_client.pipeline()
        pipe.zremrangebyscore(key, 0, now - window)
        pipe.zadd(key, {uuid.uuid4().hex: now})
        pipe.zcard(key)
        pipe.expire(key, 65)
        _, _, count, _ = await pipe.execute()
    except Exception:
        logging.exception("Rate limiter unavailable")
        count = 1

    if count > limit:
        return JSONResponse(
            status_code=429,
            content={
                "error": {
                    "code": "RATE_LIMITED",
                    "message": "Too many requests",
                    "details": {"limit_per_min": limit},
                }
            },
            headers={
                "Retry-After": "60",
                "X-RateLimit-Limit": str(limit),
                "X-RateLimit-Remaining": "0",
            },
        )

    response = await call_next(request)
    response.headers["X-RateLimit-Limit"] = str(limit)
    response.headers["X-RateLimit-Remaining"] = str(max(0, limit - count))
    return response


@app.get("/health", tags=["Health"])
async def health():
    return {"status": "ok", "service": "tomato-live", "commit": os.getenv("RENDER_GIT_COMMIT", "local")}


@app.get("/readyz", tags=["Health"])
async def readiness():
    async def probe():
        async with engine.connect() as conn:
            await conn.exec_driver_sql("SELECT 1")
        if not await redis_client.ping():
            raise RuntimeError("Cache unavailable")

    try:
        await asyncio.wait_for(probe(), timeout=8)
    except Exception:
        return JSONResponse(status_code=503, content={"status": "unavailable"})
    return {"status": "ready"}


app.include_router(eval_router.router)
app.include_router(orders.router)
app.include_router(payments.router)
app.include_router(riders.router)
app.include_router(tracking.router)
app.include_router(support.router)


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse(url="/docs")
