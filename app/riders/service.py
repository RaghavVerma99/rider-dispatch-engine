import json
import time
import uuid

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.dispatch.queue import untrack_ready_order
from app.errors import AppError
from app.orders.service import publish_order_status


async def record_location(
    session: AsyncSession,
    redis: Redis,
    *,
    rider_id: uuid.UUID,
    lat: float,
    lng: float,
) -> None:
    # Read-only lookup of active orders; positions are never written to Postgres.
    active_orders = (
        await session.execute(
            text(
                """
                SELECT id FROM orders
                WHERE rider_id = :rider_id AND status IN ('READY', 'PICKED_UP')
                """
            ),
            {"rider_id": rider_id},
        )
    ).scalars().all()

    now = time.time()
    pipe = redis.pipeline()
    pipe.geoadd("geo:riders", (lng, lat, str(rider_id)))
    pipe.zadd("riders:last_seen", {str(rider_id): now})
    for order_id in active_orders:
        event = {
            "type": "location",
            "order_id": str(order_id),
            "rider_id": str(rider_id),
            "lat": lat,
            "lng": lng,
        }
        pipe.publish(f"order:{order_id}", json.dumps(event))
    await pipe.execute()


async def list_pending_offers(
    session: AsyncSession, *, rider_id: uuid.UUID, actor_id: uuid.UUID
) -> dict:
    if actor_id != rider_id:
        raise AppError(403, "FORBIDDEN", "You can only view your own offers")
    rows = (
        await session.execute(
            text(
                """
                SELECT id, order_id FROM offers
                WHERE rider_id = :rider_id AND status = 'pending' AND expires_at > now()
                ORDER BY expires_at
                """
            ),
            {"rider_id": rider_id},
        )
    ).mappings().all()
    return {
        "offers": [
            {"offer_id": str(row["id"]), "order_id": str(row["order_id"])} for row in rows
        ]
    }


async def accept_offer(
    session: AsyncSession,
    redis: Redis,
    *,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> dict:
    response = None
    assigned = False
    order_id = None
    async with session.begin():
        lookup = (
            await session.execute(
                text("SELECT id, order_id, rider_id FROM offers WHERE id = :offer_id"),
                {"offer_id": offer_id},
            )
        ).mappings().first()
        if lookup is None:
            raise AppError(404, "NOT_FOUND", "Offer not found")
        if lookup["rider_id"] != rider_id:
            raise AppError(403, "FORBIDDEN", "This offer belongs to another rider")
        order_id = lookup["order_id"]

        order = (
            await session.execute(
                text("SELECT * FROM orders WHERE id = :order_id FOR UPDATE"),
                {"order_id": order_id},
            )
        ).mappings().first()
        if order is None:
            raise AppError(404, "NOT_FOUND", "Order not found")

        offer = (
            await session.execute(
                text("SELECT * FROM offers WHERE id = :offer_id FOR UPDATE"),
                {"offer_id": offer_id},
            )
        ).mappings().first()
        if offer is None:
            raise AppError(404, "NOT_FOUND", "Offer not found")
        if offer["rider_id"] != rider_id:
            raise AppError(403, "FORBIDDEN", "This offer belongs to another rider")

        if offer["status"] == "accepted":
            response = {
                "offer_id": str(offer_id),
                "order_id": str(order_id),
                "status": "accepted",
            }
        else:
            if offer["status"] != "pending":
                raise AppError(409, "OFFER_EXPIRED", "Offer is no longer pending")
            accepted = (
                await session.execute(
                    text(
                        """
                        UPDATE offers SET status = 'accepted'
                        WHERE id = :offer_id AND order_id = :order_id
                          AND rider_id = :rider_id AND status = 'pending'
                          AND expires_at > now()
                        RETURNING id
                        """
                    ),
                    {"offer_id": offer_id, "order_id": order_id, "rider_id": rider_id},
                )
            ).first()
            if accepted is None:
                raise AppError(409, "OFFER_EXPIRED", "Offer has expired")

            updated_order = (
                await session.execute(
                    text(
                        """
                        UPDATE orders SET rider_id = :rider_id, next_dispatch_at = NULL
                        WHERE id = :order_id AND rider_id IS NULL AND status = 'READY'
                        RETURNING *
                        """
                    ),
                    {"rider_id": rider_id, "order_id": order_id},
                )
            ).mappings().first()
            if updated_order is None:
                raise AppError(409, "ILLEGAL_TRANSITION", "Order is no longer ready for assignment")

            await session.execute(
                text(
                    """
                    INSERT INTO order_events (order_id, type, data)
                    VALUES (:order_id, 'offer_accepted', CAST(:data AS jsonb))
                    """
                ),
                {
                    "order_id": order_id,
                    "data": json.dumps({"offer_id": str(offer_id), "rider_id": str(rider_id)}),
                },
            )
            assigned = True
            response = {
                "offer_id": str(offer_id),
                "order_id": str(order_id),
                "status": "accepted",
            }

    if assigned:
        await untrack_ready_order(redis, order_id)
        await publish_order_status(
            redis,
            str(order_id),
            "READY",
            rider_id=str(rider_id),
            offer_id=str(offer_id),
        )
    return response
