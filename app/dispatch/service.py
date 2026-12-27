import asyncio
import json
import logging
import time
import uuid

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from sqlalchemy import bindparam, text

from app.config import settings
from app.db import SessionLocal
from app.dispatch.queue import (
    DISPATCH_GROUP,
    DISPATCH_STREAM,
    SWEEP_ORDERS_KEY,
    consume_sweeper_dirty,
    enqueue_dispatch,
)
from app.redis import redis_client

logger = logging.getLogger("tomato.dispatch")


async def ensure_dispatch_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(DISPATCH_STREAM, DISPATCH_GROUP, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def process_dispatch_job(redis: Redis, order_id: uuid.UUID) -> None:
    async with SessionLocal() as session:
        async with session.begin():
            row = (
                await session.execute(
                    text(
                        """
                        SELECT o.*, a.lat AS restaurant_lat, a.lng AS restaurant_lng
                        FROM orders o
                        JOIN actors a ON a.id = o.restaurant_id
                        WHERE o.id = :order_id
                        FOR UPDATE OF o
                        """
                    ),
                    {"order_id": order_id},
                )
            ).mappings().first()
            if row is None:
                return
            if row["status"] != "READY" or row["rider_id"] is not None:
                return
            pending = (
                await session.execute(
                    text(
                        "SELECT 1 FROM offers WHERE order_id = :order_id AND status = 'pending' LIMIT 1"
                    ),
                    {"order_id": order_id},
                )
            ).first()
            if pending is not None:
                return

            rest_lat = row["restaurant_lat"] if row["restaurant_lat"] is not None else row["drop_lat"]
            rest_lng = row["restaurant_lng"] if row["restaurant_lng"] is not None else row["drop_lng"]

            candidates = await redis.execute_command(
                "GEOSEARCH",
                "geo:riders",
                "FROMLONLAT",
                float(rest_lng),
                float(rest_lat),
                "BYRADIUS",
                float(settings.dispatch_radius_km),
                "km",
                "ASC",
                "COUNT",
                50,
            )
            online: list[str] = []
            if candidates:
                candidates = [str(c) for c in candidates]
                scores = await redis.zmscore("riders:last_seen", candidates)
                cutoff = time.time() - 60.0
                for rider, score in zip(candidates, scores):
                    if score is not None and float(score) >= cutoff:
                        online.append(rider)

            current_round = row["dispatch_round"]
            offered_rows = (
                await session.execute(
                    text(
                        "SELECT rider_id FROM offers WHERE order_id = :order_id AND round = :round"
                    ),
                    {"order_id": order_id, "round": current_round},
                )
            ).scalars().all()
            offered_this_round = {str(r) for r in offered_rows}

            capacity_by_rider: dict[str, tuple[int, int]] = {}
            valid_online: list[str] = []
            for rider_value in online:
                try:
                    uuid.UUID(rider_value)
                    valid_online.append(rider_value)
                except ValueError:
                    continue
            if valid_online:
                capacity_query = text(
                    "SELECT actor_id, load, capacity FROM riders WHERE actor_id IN :ids"
                ).bindparams(bindparam("ids", expanding=True))
                rows = (
                    await session.execute(
                        capacity_query,
                        {"ids": [uuid.UUID(x) for x in valid_online]},
                    )
                ).mappings().all()
                capacity_by_rider = {
                    str(row["actor_id"]): (row["load"], row["capacity"]) for row in rows
                }

            skipped_already_offered = False
            for rider in valid_online:
                if rider in offered_this_round:
                    skipped_already_offered = True
                    continue
                load_info = capacity_by_rider.get(rider)
                if load_info is None or load_info[0] >= load_info[1]:
                    continue
                reserved = (
                    await session.execute(
                        text(
                            """
                            UPDATE riders SET load = load + 1
                            WHERE actor_id = :rider_id AND load < capacity
                            RETURNING actor_id
                            """
                        ),
                        {"rider_id": uuid.UUID(rider)},
                    )
                ).first()
                if reserved is None:
                    continue
                offer_id = uuid.uuid4()
                await session.execute(
                    text(
                        """
                        INSERT INTO offers (id, order_id, rider_id, round, status, expires_at)
                        VALUES (
                            :offer_id, :order_id, :rider_id, :round, 'pending',
                            now() + make_interval(secs => :ttl)
                        )
                        """
                    ),
                    {
                        "offer_id": offer_id,
                        "order_id": order_id,
                        "rider_id": uuid.UUID(rider),
                        "round": current_round,
                        "ttl": float(settings.offer_ttl_s),
                    },
                )
                await session.execute(
                    text(
                        "UPDATE orders SET next_dispatch_at = NULL WHERE id = :order_id AND status = 'READY'"
                    ),
                    {"order_id": order_id},
                )
                await session.execute(
                    text(
                        """
                        INSERT INTO order_events (order_id, type, data)
                        VALUES (:order_id, 'offer_created', CAST(:data AS jsonb))
                        """
                    ),
                    {
                        "order_id": order_id,
                        "data": json.dumps(
                            {
                                "offer_id": str(offer_id),
                                "rider_id": rider,
                                "round": current_round,
                            }
                        ),
                    },
                )
                return

            if skipped_already_offered:
                await session.execute(
                    text(
                        """
                        UPDATE orders
                        SET dispatch_round = dispatch_round + 1,
                            next_dispatch_at = now() + interval '3 seconds'
                        WHERE id = :order_id AND status = 'READY' AND rider_id IS NULL
                        """
                    ),
                    {"order_id": order_id},
                )
            else:
                await session.execute(
                    text(
                        """
                        UPDATE orders SET next_dispatch_at = now() + interval '3 seconds'
                        WHERE id = :order_id AND status = 'READY' AND rider_id IS NULL
                        """
                    ),
                    {"order_id": order_id},
                )


async def run_worker(redis: Redis) -> None:
    await ensure_dispatch_group(redis)
    consumer = f"worker-{uuid.uuid4().hex[:8]}"
    while True:
        try:
            response = await redis.xreadgroup(
                DISPATCH_GROUP,
                consumer,
                {DISPATCH_STREAM: ">"},
                count=10,
                block=2000,
            )
            if not response:
                continue
            for _stream, messages in response:
                for message_id, fields in messages:
                    order_value = fields.get("order_id")
                    try:
                        if order_value:
                            await process_dispatch_job(redis, uuid.UUID(str(order_value)))
                    except Exception:
                        logger.exception("dispatch job failed for message %s", message_id)
                    finally:
                        try:
                            await redis.xack(DISPATCH_STREAM, DISPATCH_GROUP, message_id)
                        except Exception:
                            logger.exception("failed to ack dispatch message %s", message_id)
        except asyncio.CancelledError:
            raise
        except ResponseError as exc:
            if "NOGROUP" in str(exc):
                await ensure_dispatch_group(redis)
            else:
                logger.exception("redis error in dispatch worker")
                await asyncio.sleep(1.0)
        except Exception:
            logger.exception("dispatch worker error")
            await asyncio.sleep(1.0)


async def expire_offer(redis: Redis, offer_id: uuid.UUID, order_id: uuid.UUID) -> None:
    async with SessionLocal() as session:
        async with session.begin():
            order = (
                await session.execute(
                    text("SELECT id FROM orders WHERE id = :order_id FOR UPDATE"),
                    {"order_id": order_id},
                )
            ).first()
            if order is None:
                return
            expired = (
                await session.execute(
                    text(
                        """
                        UPDATE offers SET status = 'expired'
                        WHERE id = :offer_id AND status = 'pending' AND expires_at <= now()
                        RETURNING rider_id
                        """
                    ),
                    {"offer_id": offer_id},
                )
            ).mappings().first()
            if expired is None:
                return
            rider_id = expired["rider_id"]
            await session.execute(
                text("UPDATE riders SET load = load - 1 WHERE actor_id = :rider_id AND load > 0"),
                {"rider_id": rider_id},
            )
            await session.execute(
                text(
                    """
                    UPDATE orders SET next_dispatch_at = now()
                    WHERE id = :order_id AND status = 'READY' AND rider_id IS NULL
                    """
                ),
                {"order_id": order_id},
            )
            await session.execute(
                text(
                    """
                    INSERT INTO order_events (order_id, type, data)
                    VALUES (:order_id, 'offer_expired', CAST(:data AS jsonb))
                    """
                ),
                {
                    "order_id": order_id,
                    "data": json.dumps({"offer_id": str(offer_id), "rider_id": str(rider_id)}),
                },
            )


async def sweep_expired_offers(redis: Redis) -> None:
    async with SessionLocal() as session:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT id, order_id FROM offers
                    WHERE status = 'pending' AND expires_at <= now()
                    ORDER BY expires_at
                    LIMIT 200
                    """
                )
            )
        ).mappings().all()
    for row in rows:
        await expire_offer(redis, row["id"], row["order_id"])


async def requeue_ready_orders(redis: Redis) -> None:
    async with SessionLocal() as session:
        rows = (
            await session.execute(
                text(
                    """
                    SELECT o.id FROM orders o
                    WHERE o.status = 'READY' AND o.rider_id IS NULL
                      AND o.next_dispatch_at <= now()
                      AND NOT EXISTS (
                        SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'pending'
                      )
                    ORDER BY o.next_dispatch_at
                    LIMIT 200
                    """
                )
            )
        ).scalars().all()
    for order_id in rows:
        async with SessionLocal() as session:
            async with session.begin():
                updated = (
                    await session.execute(
                        text(
                            """
                            UPDATE orders
                            SET next_dispatch_at = now() + interval '3 seconds'
                            WHERE id = :order_id AND status = 'READY' AND rider_id IS NULL
                              AND next_dispatch_at <= now()
                              AND NOT EXISTS (
                                SELECT 1 FROM offers f
                                WHERE f.order_id = orders.id AND f.status = 'pending'
                              )
                            RETURNING id
                            """
                        ),
                        {"order_id": order_id},
                    )
                ).first()
            if updated is not None:
                await enqueue_dispatch(redis, order_id)


async def cleanup_offline_riders(redis: Redis) -> None:
    cutoff = time.time() - 60.0
    stale = await redis.zrangebyscore("riders:last_seen", "-inf", f"({cutoff}", start=0, num=500)
    if not stale:
        return
    pipe = redis.pipeline()
    pipe.zrem("geo:riders", *stale)
    pipe.zrem("riders:last_seen", *stale)
    await pipe.execute()


async def reconcile_sweeper_orders(redis: Redis) -> None:
    active = set(await redis.smembers(SWEEP_ORDERS_KEY))
    async with SessionLocal() as session:
        rows = (
            await session.execute(
                text(
                    "SELECT id FROM orders WHERE status = 'READY' AND rider_id IS NULL"
                )
            )
        ).scalars().all()
    ready = {str(order_id) for order_id in rows}
    to_add = ready - active
    to_remove = active - ready
    if not to_add and not to_remove:
        return
    pipe = redis.pipeline()
    if to_add:
        pipe.sadd(SWEEP_ORDERS_KEY, *sorted(to_add))
    if to_remove:
        pipe.srem(SWEEP_ORDERS_KEY, *sorted(to_remove))
    await pipe.execute()


async def prune_sweeper_orders(redis: Redis) -> bool:
    active = set(await redis.smembers(SWEEP_ORDERS_KEY))
    if not active:
        return False
    valid_ids: list[uuid.UUID] = []
    invalid: set[str] = set()
    for value in active:
        try:
            valid_ids.append(uuid.UUID(str(value)))
        except ValueError:
            invalid.add(value)
    ready: set[str] = set()
    if valid_ids:
        query = text(
            """
            SELECT id FROM orders
            WHERE id IN :ids AND status = 'READY' AND rider_id IS NULL
            """
        ).bindparams(bindparam("ids", expanding=True))
        async with SessionLocal() as session:
            rows = (await session.execute(query, {"ids": valid_ids})).scalars().all()
            ready = {str(order_id) for order_id in rows}
    stale = (active - ready) | invalid
    if stale:
        await redis.srem(SWEEP_ORDERS_KEY, *sorted(stale))
    return bool(ready)


async def sweep_once(redis: Redis) -> None:
    # The Redis set tracks READY unassigned orders. If it is empty there is no
    # offer to expire and no order to requeue, so the sweeper stays off Postgres.
    if await prune_sweeper_orders(redis):
        await sweep_expired_offers(redis)
        await requeue_ready_orders(redis)
    await cleanup_offline_riders(redis)


async def run_sweeper(redis: Redis) -> None:
    # A per-instance Redis key detects a Redis flush/restart while this process
    # is still alive; the startup reconcile covers orders left READY in Postgres.
    instance_key = f"sweeper:instance:{uuid.uuid4().hex}"
    initialized = False
    needs_reconcile = True
    while True:
        try:
            if consume_sweeper_dirty():
                needs_reconcile = True
            if not initialized or not await redis.exists(instance_key):
                await redis.set(instance_key, "1")
                initialized = True
                needs_reconcile = True
            if needs_reconcile:
                await reconcile_sweeper_orders(redis)
                needs_reconcile = False
            await sweep_once(redis)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("sweeper error")
        await asyncio.sleep(1.0)
