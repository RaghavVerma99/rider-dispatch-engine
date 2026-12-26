from redis.asyncio import Redis

DISPATCH_STREAM = "dispatch:jobs"
DISPATCH_GROUP = "dispatchers"


async def enqueue_dispatch(redis: Redis, order_id) -> None:
    await redis.xadd(
        DISPATCH_STREAM,
        {"order_id": str(order_id)},
        maxlen=10000,
        approximate=True,
    )
