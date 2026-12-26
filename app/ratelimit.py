import math
import time

from redis.asyncio import Redis

from app.config import settings
from app.errors import AppError


async def enforce_rate_limit(redis: Redis, *, route: str, actor_key: str) -> None:
    now = time.time()
    minute = int(now // 60)
    key = f"rl:{route}:{actor_key}:{minute}"
    count = await redis.incr(key)
    if count == 1:
        await redis.expire(key, 120)
    limit = settings.rate_limit_per_min
    if count > limit:
        retry_after = max(1, math.ceil((minute + 1) * 60 - now))
        raise AppError(
            429,
            "RATE_LIMITED",
            "Too many requests, retry later",
            {"retry_after": retry_after},
            headers={"Retry-After": str(retry_after)},
        )
