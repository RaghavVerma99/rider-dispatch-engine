import hashlib
import json
import logging
import uuid

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.dispatch.queue import enqueue_dispatch, track_ready_order, untrack_ready_order
from app.errors import AppError

logger = logging.getLogger("tomato.orders")

ALLOWED_TARGETS = {
    "customer": {"CANCELLED"},
    "restaurant": {"ACCEPTED", "READY", "CANCELLED"},
    "rider": {"PICKED_UP", "DELIVERED"},
    "admin": {"CANCELLED"},
}


def order_to_dict(row) -> dict:
    items = row["items"]
    if isinstance(items, str):
        items = json.loads(items)
    return {
        "id": str(row["id"]),
        "status": row["status"],
        "total": int(row["total"]),
        "payment_status": row["payment_status"],
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
        "rider_id": str(row["rider_id"]) if row["rider_id"] is not None else None,
        "items": items,
        "delivery": {"lat": row["drop_lat"], "lng": row["drop_lng"]},
        "created_at": row["created_at"].isoformat(),
    }


async def publish_order_status(redis: Redis, order_id: str, status: str, **extra) -> None:
    event = {"type": "status", "order_id": str(order_id), "status": status, **extra}
    try:
        await redis.publish(f"order:{order_id}", json.dumps(event))
    except Exception:
        # The database commit is authoritative; a missed notification is
        # recoverable by the next status update or SSE snapshot.
        logger.warning("failed to publish status for order %s", order_id, exc_info=True)


async def create_order(
    session: AsyncSession,
    *,
    customer_id: uuid.UUID,
    idempotency_key: str,
    body: dict,
) -> dict:
    restaurant_id = uuid.UUID(str(body["restaurant_id"]))
    items = body["items"]
    total = sum(int(item["qty"]) * int(item["price"]) for item in items)
    if total <= 0:
        raise AppError(
            422,
            "VALIDATION_ERROR",
            "Order total must be positive",
            [{"loc": ["body", "items"], "msg": "Total must be greater than zero", "type": "value_error"}],
        )

    request_hash = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    stored_response = None
    async with session.begin():
        restaurant = (
            await session.execute(
                text("SELECT id FROM actors WHERE id = :id AND role = 'restaurant'"),
                {"id": restaurant_id},
            )
        ).first()
        if restaurant is None:
            raise AppError(
                422,
                "VALIDATION_ERROR",
                "Restaurant not found",
                [{"loc": ["body", "restaurant_id"], "msg": "Restaurant does not exist", "type": "value_error"}],
            )
        inserted = (
            await session.execute(
                text(
                    """
                    INSERT INTO idempotency_keys (customer_id, key, request_hash)
                    VALUES (:customer_id, :key, :hash)
                    ON CONFLICT (customer_id, key) DO NOTHING
                    RETURNING key
                    """
                ),
                {"customer_id": customer_id, "key": idempotency_key, "hash": request_hash},
            )
        ).first()

        if inserted is None:
            row = (
                await session.execute(
                    text(
                        """
                        SELECT request_hash, response FROM idempotency_keys
                        WHERE customer_id = :customer_id AND key = :key
                        """
                    ),
                    {"customer_id": customer_id, "key": idempotency_key},
                )
            ).mappings().first()
            if row is None:
                raise AppError(409, "CONFLICT", "Idempotency key is being processed, retry")
            if row["request_hash"] != request_hash:
                raise AppError(
                    422,
                    "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency-Key was already used with a different request",
                )
            stored_response = row["response"]
            if isinstance(stored_response, str):
                stored_response = json.loads(stored_response)
        else:
            order_id = uuid.uuid4()
            order_row = (
                await session.execute(
                    text(
                        """
                        INSERT INTO orders (
                            id, customer_id, restaurant_id, status, payment_status,
                            total, items, drop_lat, drop_lng
                        )
                        VALUES (
                            :id, :customer_id, :restaurant_id, 'PLACED', 'PENDING',
                            :total, CAST(:items AS jsonb), :drop_lat, :drop_lng
                        )
                        RETURNING *
                        """
                    ),
                    {
                        "id": order_id,
                        "customer_id": customer_id,
                        "restaurant_id": restaurant_id,
                        "total": total,
                        "items": json.dumps(items),
                        "drop_lat": body["delivery"]["lat"],
                        "drop_lng": body["delivery"]["lng"],
                    },
                )
            ).mappings().first()
            await session.execute(
                text(
                    "INSERT INTO order_events (order_id, type, data) VALUES (:order_id, 'created', '{}'::jsonb)"
                ),
                {"order_id": order_id},
            )
            stored_response = order_to_dict(order_row)
            await session.execute(
                text(
                    """
                    UPDATE idempotency_keys SET response = CAST(:response AS jsonb)
                    WHERE customer_id = :customer_id AND key = :key
                    """
                ),
                {
                    "response": json.dumps(stored_response),
                    "customer_id": customer_id,
                    "key": idempotency_key,
                },
            )
    return stored_response


async def get_order_for_actor(session: AsyncSession, *, order_id: uuid.UUID, actor) -> dict:
    row = (
        await session.execute(text("SELECT * FROM orders WHERE id = :id"), {"id": order_id})
    ).mappings().first()
    if row is None:
        raise AppError(404, "NOT_FOUND", "Order not found")
    if actor.role != "admin":
        allowed_ids = {row["customer_id"], row["restaurant_id"], row["rider_id"]}
        if actor.id not in allowed_ids:
            raise AppError(403, "FORBIDDEN", "You do not have access to this order")
    return order_to_dict(row)


async def _lock_order(session: AsyncSession, order_id: uuid.UUID):
    row = (
        await session.execute(
            text("SELECT * FROM orders WHERE id = :id FOR UPDATE"), {"id": order_id}
        )
    ).mappings().first()
    if row is None:
        raise AppError(404, "NOT_FOUND", "Order not found")
    return row


async def _release_rider_slot(session: AsyncSession, rider_id: uuid.UUID) -> None:
    await session.execute(
        text("UPDATE riders SET load = load - 1 WHERE actor_id = :id AND load > 0"),
        {"id": rider_id},
    )


async def _add_event(session: AsyncSession, order_id: uuid.UUID, event_type: str, data: dict) -> None:
    await session.execute(
        text("INSERT INTO order_events (order_id, type, data) VALUES (:order_id, :type, CAST(:data AS jsonb))"),
        {"order_id": order_id, "type": event_type, "data": json.dumps(data)},
    )


async def update_order_status(
    session: AsyncSession,
    redis: Redis,
    *,
    order_id: uuid.UUID,
    actor,
    target_status: str,
) -> dict:
    if actor.role not in ALLOWED_TARGETS or target_status not in ALLOWED_TARGETS[actor.role]:
        raise AppError(403, "FORBIDDEN", "Role cannot perform this transition")

    should_enqueue = False
    publish_status = None
    publish_extra = {}
    result_order = None

    async with session.begin():
        # Lock order first (lock order: orders -> offers -> riders), then each
        # transition is a single conditional UPDATE on the expected current state.
        row = await _lock_order(session, order_id)

        if actor.role == "customer" and row["customer_id"] != actor.id:
            raise AppError(403, "FORBIDDEN", "You do not own this order")
        if actor.role == "restaurant" and row["restaurant_id"] != actor.id:
            raise AppError(403, "FORBIDDEN", "You do not own this order")
        if actor.role == "rider" and row["rider_id"] != actor.id:
            raise AppError(403, "FORBIDDEN", "You do not own this order")

        if target_status == "ACCEPTED":
            updated = (
                await session.execute(
                    text(
                        """
                        UPDATE orders SET status = 'ACCEPTED', accepted_at = now()
                        WHERE id = :id AND status = 'PLACED' AND payment_status = 'PAID'
                        RETURNING *
                        """
                    ),
                    {"id": order_id},
                )
            ).mappings().first()
            if updated is None:
                if row["status"] == "PLACED" and row["payment_status"] != "PAID":
                    raise AppError(409, "PAYMENT_REQUIRED", "Order must be paid before acceptance")
                raise AppError(
                    409, "ILLEGAL_TRANSITION", f"Cannot accept an order in {row['status']}"
                )
        elif target_status == "READY":
            updated = (
                await session.execute(
                    text(
                        """
                        UPDATE orders SET status = 'READY', ready_at = now(), next_dispatch_at = now()
                        WHERE id = :id AND status = 'ACCEPTED'
                        RETURNING *
                        """
                    ),
                    {"id": order_id},
                )
            ).mappings().first()
            if updated is None:
                raise AppError(
                    409, "ILLEGAL_TRANSITION", f"Cannot mark ready an order in {row['status']}"
                )
            should_enqueue = True
        elif target_status == "PICKED_UP":
            updated = (
                await session.execute(
                    text(
                        """
                        UPDATE orders SET status = 'PICKED_UP', picked_up_at = now()
                        WHERE id = :id AND status = 'READY' AND rider_id = :rider_id
                        RETURNING *
                        """
                    ),
                    {"id": order_id, "rider_id": actor.id},
                )
            ).mappings().first()
            if updated is None:
                raise AppError(
                    409, "ILLEGAL_TRANSITION", f"Cannot pick up an order in {row['status']}"
                )
        elif target_status == "DELIVERED":
            updated = (
                await session.execute(
                    text(
                        """
                        UPDATE orders SET status = 'DELIVERED'
                        WHERE id = :id AND status = 'PICKED_UP' AND rider_id = :rider_id
                        RETURNING *
                        """
                    ),
                    {"id": order_id, "rider_id": actor.id},
                )
            ).mappings().first()
            if updated is None:
                raise AppError(
                    409, "ILLEGAL_TRANSITION", f"Cannot deliver an order in {row['status']}"
                )
            await _release_rider_slot(session, actor.id)
        elif target_status == "CANCELLED":
            allowed_sql = (
                "status IN ('PLACED', 'ACCEPTED')"
                if actor.role == "customer"
                else "status IN ('PLACED', 'ACCEPTED', 'READY')"
            )
            updated = (
                await session.execute(
                    text(
                        f"UPDATE orders SET status = 'CANCELLED' WHERE id = :id AND {allowed_sql} "
                        "RETURNING *"
                    ),
                    {"id": order_id},
                )
            ).mappings().first()
            if updated is None:
                raise AppError(
                    409, "ILLEGAL_TRANSITION", f"Cannot cancel an order in {row['status']}"
                )
            pending_offer = (
                await session.execute(
                    text(
                        """
                        SELECT id, rider_id FROM offers
                        WHERE order_id = :order_id AND status = 'pending'
                        FOR UPDATE
                        """
                    ),
                    {"order_id": order_id},
                )
            ).mappings().first()
            if pending_offer is not None:
                cancelled = (
                    await session.execute(
                        text(
                            """
                            UPDATE offers SET status = 'cancelled'
                            WHERE id = :offer_id AND status = 'pending'
                            RETURNING rider_id
                            """
                        ),
                        {"offer_id": pending_offer["id"]},
                    )
                ).mappings().first()
                if cancelled is not None:
                    await _release_rider_slot(session, cancelled["rider_id"])
            elif updated["rider_id"] is not None:
                await _release_rider_slot(session, updated["rider_id"])
        else:
            raise AppError(409, "ILLEGAL_TRANSITION", "Unsupported transition")

        await _add_event(session, order_id, "status", {"status": target_status})
        result_order = order_to_dict(updated)
        publish_status = target_status

    if should_enqueue:
        await track_ready_order(redis, order_id)
        try:
            await enqueue_dispatch(redis, order_id)
        except Exception:
            # READY sets next_dispatch_at=now(), so the sweeper requeues it.
            logger.warning("failed to enqueue order %s; sweeper will retry", order_id, exc_info=True)
    if target_status in {"PICKED_UP", "DELIVERED", "CANCELLED"}:
        await untrack_ready_order(redis, order_id)
    if publish_status:
        await publish_order_status(redis, str(order_id), publish_status, **publish_extra)
    return result_order
