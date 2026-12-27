import logging

from redis.asyncio import Redis

DISPATCH_STREAM = "dispatch:jobs"
DISPATCH_GROUP = "dispatchers"
SWEEP_ORDERS_KEY = "sweeper:ready_orders"

logger = logging.getLogger("tomato.dispatch")
_reconcile_needed = False


def mark_sweeper_dirty() -> None:
    global _reconcile_needed
    _reconcile_needed = True


def consume_sweeper_dirty() -> bool:
    global _reconcile_needed
    dirty = _reconcile_needed
    _reconcile_needed = False
    return dirty


async def track_ready_order(redis: Redis, order_id) -> None:
    try:
        await redis.sadd(SWEEP_ORDERS_KEY, str(order_id))
    except Exception:
        mark_sweeper_dirty()
        logger.warning("failed to track ready order %s for sweeper", order_id, exc_info=True)


async def untrack_ready_order(redis: Redis, order_id) -> None:
    try:
        await redis.srem(SWEEP_ORDERS_KEY, str(order_id))
    except Exception:
        mark_sweeper_dirty()
        logger.warning("failed to untrack order %s for sweeper", order_id, exc_info=True)


async def enqueue_dispatch(redis: Redis, order_id) -> None:
    await redis.xadd(
        DISPATCH_STREAM,
        {"order_id": str(order_id)},
        maxlen=10000,
        approximate=True,
    )
