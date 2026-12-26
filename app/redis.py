from redis.asyncio import Redis

from app.config import settings

redis_client: Redis = Redis.from_url(
    settings.redis_url,
    decode_responses=True,
    max_connections=settings.redis_max_connections,
)
# SSE subscriptions hold one connection for the lifetime of each stream, so
# they get a separate pool and cannot starve ordinary commands such as health
# checks, rate limits, dispatch queue reads and location writes.
pubsub_redis_client: Redis = Redis.from_url(
    settings.redis_url,
    decode_responses=True,
    max_connections=settings.redis_pubsub_max_connections,
)


async def check_redis() -> None:
    await redis_client.ping()


async def close_redis() -> None:
    await redis_client.aclose()
    await pubsub_redis_client.aclose()
