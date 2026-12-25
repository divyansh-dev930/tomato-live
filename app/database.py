import ssl

import redis.asyncio as aioredis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.config import settings

connect_args = {}
if "neon.tech" in settings.DATABASE_URL or "ssl=require" in settings.DATABASE_URL:
    connect_args["ssl"] = ssl.create_default_context()

db_url = settings.DATABASE_URL.split("?")[0]
engine = create_async_engine(
    db_url,
    echo=False,
    pool_pre_ping=True,
    pool_size=15,
    max_overflow=25,
    connect_args=connect_args,
)
AsyncSessionLocal = async_sessionmaker(
    engine, class_=AsyncSession, expire_on_commit=False
)

redis_client = aioredis.from_url(settings.REDIS_URL, decode_responses=True)


class Base(DeclarativeBase):
    pass


async def get_db():
    async with AsyncSessionLocal() as session:
        yield session
