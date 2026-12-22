import asyncio
import time
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from app.config import settings
from app.database import engine, Base, redis_client
from app.errors import AppError, app_error_handler, validation_error_handler
from app.routers import eval as eval_router, orders, payments, riders, tracking, support
from app.services.dispatch_worker import dispatch_worker_loop

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    worker_task = asyncio.create_task(dispatch_worker_loop())
    yield
    worker_task.cancel()
    try:
        await worker_task
    except asyncio.CancelledError:
        pass
    await redis_client.close()
    await engine.dispose()

app = FastAPI(
    title="Tomato Live - Order Dispatch & Realtime Tracking API",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
)
from fastapi.middleware.cors import CORSMiddleware
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])


app.add_exception_handler(AppError, app_error_handler)
app.add_exception_handler(RequestValidationError, validation_error_handler)

# Bonus: Redis Sliding-Window Rate Limiter Middleware
@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    path = request.url.path
    if path in {"/health", "/docs", "/openapi.json"} or path.startswith("/api/eval"):
        return await call_next(request)

    client_ip = request.client.host if request.client else "unknown"
    key = f"ratelimit:{client_ip}"
    now = time.time()
    window = 60.0
    limit = settings.RATE_LIMIT_PER_MIN

    try:
        pipe = redis_client.pipeline()
        pipe.zremrangebyscore(key, 0, now - window)
        pipe.zadd(key, {f"{now}": now})
        pipe.zcard(key)
        pipe.expire(key, 65)
        _, _, count, _ = await pipe.execute()
    except Exception:
        count = 1

    if count > limit:
        return JSONResponse(
            status_code=429,
            content={"error": {"code": "RATE_LIMITED", "message": "Too many requests", "details": {"limit_per_min": limit}}},
            headers={"X-RateLimit-Limit": str(limit), "X-RateLimit-Remaining": "0"},
        )

    response = await call_next(request)
    response.headers["X-RateLimit-Limit"] = str(limit)
    response.headers["X-RateLimit-Remaining"] = str(max(0, limit - count))
    return response

@app.get("/health", tags=["Health"])
async def health():
    return {"status": "ok", "service": "tomato-live"}

app.include_router(eval_router.router)
app.include_router(orders.router)
app.include_router(payments.router)
app.include_router(riders.router)
app.include_router(tracking.router)
app.include_router(support.router)

from fastapi.responses import RedirectResponse

@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse(url="/docs")
