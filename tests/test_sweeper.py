import pytest

from app import dispatch
from app.dispatch.queue import (
    SWEEP_ORDERS_KEY,
    track_ready_order,
    untrack_ready_order,
)
from app.dispatch.service import sweep_once


@pytest.mark.asyncio
async def test_sweeper_skips_postgres_when_no_ready_orders(monkeypatch):
    class EmptyRedis:
        async def smembers(self, key):
            assert key == SWEEP_ORDERS_KEY
            return set()

        async def zrangebyscore(self, *args, **kwargs):
            return []

    def fail_session():
        raise AssertionError("sweeper queried Postgres with no ready orders")

    monkeypatch.setattr(dispatch.service, "SessionLocal", fail_session)
    await sweep_once(EmptyRedis())


@pytest.mark.asyncio
async def test_ready_order_tracking_set(redis):
    order_id = "00000000-0000-0000-0000-000000000001"
    await track_ready_order(redis, order_id)
    assert await redis.sismember(SWEEP_ORDERS_KEY, order_id) == 1
    await untrack_ready_order(redis, order_id)
    assert await redis.sismember(SWEEP_ORDERS_KEY, order_id) == 0
