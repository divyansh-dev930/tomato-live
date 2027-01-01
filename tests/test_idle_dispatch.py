import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
from app.services import dispatch_worker as worker


@pytest.mark.asyncio
@pytest.mark.parametrize("ping_during_commit", [False, True])
async def test_offline_wait_and_rider_wakeup(monkeypatch, ping_during_commit):
    """The worker should park with no riders and never miss a new heartbeat."""
    parked = asyncio.Event()
    resumed = asyncio.Event()
    release = asyncio.Event()
    calls = []

    @asynccontextmanager
    async def transaction():
        yield None

    async def check(db):
        calls.append(1)
        if len(calls) == 1:
            if ping_during_commit:
                worker.rider_online()
            return worker.NO_RIDERS
        resumed.set()
        await release.wait()

    async def count(*args):
        parked.set()
        return int(ping_during_commit)

    monkeypatch.setattr(worker, "_signal", asyncio.Event())
    monkeypatch.setattr(worker, "_offline_until", 0.0)
    monkeypatch.setattr(worker.AsyncSessionLocal, "begin", transaction)
    monkeypatch.setattr(worker, "process", check)
    monkeypatch.setattr(worker.redis_client, "zcount", AsyncMock(side_effect=count))
    task = asyncio.create_task(worker.dispatch_worker_loop())
    try:
        await asyncio.wait_for(parked.wait(), 2)
        if not ping_during_commit:
            worker.wake_workers()
            await asyncio.sleep(0.05)
            assert len(calls) == 1
            worker.rider_online()
        await asyncio.wait_for(resumed.wait(), 2)
        assert len(calls) == 2
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
