import json
import math
import time
from datetime import datetime, timezone

from fastapi.responses import StreamingResponse
from redis.exceptions import RedisError
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import SessionLocal
from app.errors import AppError
from app.orders.service import order_to_dict


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    radius = 6371.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)
    a = (
        math.sin(d_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    )
    return 2 * radius * math.asin(min(1.0, math.sqrt(a)))


def travel_minutes(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    km = haversine_km(lat1, lng1, lat2, lng2)
    return km * settings.road_factor / settings.rider_speed_kmh * 60.0


async def fetch_tracking_order(session: AsyncSession, order_id) -> dict | None:
    row = (
        await session.execute(
            text(
                """
                SELECT o.*, a.lat AS restaurant_lat, a.lng AS restaurant_lng, now() AS db_now
                FROM orders o
                JOIN actors a ON a.id = o.restaurant_id
                WHERE o.id = :order_id
                """
            ),
            {"order_id": order_id},
        )
    ).mappings().first()
    return dict(row) if row is not None else None


async def get_rider_position(redis: Redis, rider_id) -> tuple[float, float] | None:
    if rider_id is None:
        return None
    pos = await redis.geopos("geo:riders", str(rider_id))
    if not pos or not pos[0]:
        return None
    lng, lat = float(pos[0][0]), float(pos[0][1])
    return (lat, lng)


def _prep_remaining_minutes(order: dict, now: datetime) -> float:
    base = order.get("accepted_at") or order.get("created_at") or now
    elapsed = max(0.0, (now - base).total_seconds() / 60.0)
    return max(0.0, settings.prep_time_min - elapsed)


def compute_eta(order: dict, rider_pos: tuple[float, float] | None, now: datetime) -> dict:
    status = order["status"]
    if status in ("DELIVERED", "CANCELLED"):
        return {
            "eta_minutes": 0.0,
            "eta_reason": "ORDER_CLOSED",
            "estimated": False,
        }

    rest_lat = order["restaurant_lat"] if order["restaurant_lat"] is not None else order["drop_lat"]
    rest_lng = order["restaurant_lng"] if order["restaurant_lng"] is not None else order["drop_lng"]
    drop_lat, drop_lng = order["drop_lat"], order["drop_lng"]
    rest_to_drop = travel_minutes(rest_lat, rest_lng, drop_lat, drop_lng)
    prep_remaining = _prep_remaining_minutes(order, now)

    if order["rider_id"] is None or rider_pos is None:
        # Every open order gets an estimate, even before a rider has pinged.
        total = max(prep_remaining, 5.0) + rest_to_drop
        return {
            "eta_minutes": round(total, 1),
            "eta_reason": "NO_RIDER_ASSIGNED" if order["rider_id"] is None else "NO_RIDER_LOCATION",
            "estimated": True,
        }

    rider_lat, rider_lng = rider_pos
    if status == "PICKED_UP":
        total = travel_minutes(rider_lat, rider_lng, drop_lat, drop_lng)
    else:
        to_restaurant = travel_minutes(rider_lat, rider_lng, rest_lat, rest_lng)
        total = max(to_restaurant, prep_remaining) + rest_to_drop
    return {"eta_minutes": round(total, 1), "eta_reason": None, "estimated": False}


def build_snapshot(order: dict, rider_pos: tuple[float, float] | None) -> dict:
    data = order_to_dict(order)
    eta = compute_eta(order, rider_pos, order["db_now"])
    data.update(eta)
    if rider_pos is not None:
        data["rider_location"] = {"lat": rider_pos[0], "lng": rider_pos[1]}
    else:
        data["rider_location"] = None
    return data


def sse_event(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


async def authorize_tracking(session: AsyncSession, *, order_id, actor) -> None:
    from app.errors import AppError

    row = (
        await session.execute(
            text("SELECT customer_id FROM orders WHERE id = :order_id"),
            {"order_id": order_id},
        )
    ).first()
    if row is None:
        raise AppError(404, "NOT_FOUND", "Order not found")
    if actor.role == "admin":
        return
    if actor.role != "customer" or row[0] != actor.id:
        raise AppError(403, "FORBIDDEN", "You cannot track this order")


async def tracking_stream(order_id, redis: Redis, pubsub, order: dict, rider_pos):
    channel = f"order:{order_id}"
    try:
        yield sse_event("snapshot", build_snapshot(order, rider_pos))
        current_order = order
        if order["status"] in ("DELIVERED", "CANCELLED"):
            return

        last_heartbeat = time.monotonic()
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is None:
                if time.monotonic() - last_heartbeat >= 15.0:
                    yield ": keepalive\n\n"
                    last_heartbeat = time.monotonic()
                continue
            if message.get("type") != "message":
                continue
            try:
                payload = json.loads(message["data"])
            except (TypeError, json.JSONDecodeError):
                continue
            event_type = payload.get("type")
            if event_type == "status":
                async with SessionLocal() as session:
                    fresh = await fetch_tracking_order(session, order_id)
                if fresh is None:
                    continue
                current_order = fresh
                status_data = {
                    "order_id": str(order_id),
                    "status": fresh["status"],
                    "payment_status": fresh["payment_status"],
                }
                if fresh["rider_id"] is not None:
                    status_data["rider_id"] = str(fresh["rider_id"])
                yield sse_event("status", status_data)
                rider_pos = await get_rider_position(redis, fresh["rider_id"])
                eta = compute_eta(fresh, rider_pos, fresh["db_now"])
                yield sse_event("eta", {"order_id": str(order_id), **eta})
                last_heartbeat = time.monotonic()
                if fresh["status"] in ("DELIVERED", "CANCELLED"):
                    return
            elif event_type == "location":
                lat = payload.get("lat")
                lng = payload.get("lng")
                if lat is None or lng is None:
                    continue
                location_data = {
                    "order_id": str(order_id),
                    "rider_id": payload.get("rider_id"),
                    "lat": lat,
                    "lng": lng,
                }
                yield sse_event("location", location_data)
                rider_pos = (float(lat), float(lng))
                if current_order is not None:
                    eta = compute_eta(
                        current_order, rider_pos, datetime.now(timezone.utc)
                    )
                    yield sse_event("eta", {"order_id": str(order_id), **eta})
                last_heartbeat = time.monotonic()
    finally:
        try:
            await pubsub.unsubscribe(channel)
        except Exception:
            pass
        try:
            await pubsub.aclose()
        except Exception:
            pass


async def stream_response(order_id, redis: Redis) -> StreamingResponse:
    channel = f"order:{order_id}"
    pubsub = redis.pubsub()
    try:
        # Establish the subscription before fetching the snapshot to avoid a gap.
        # Complete both steps before StreamingResponse sends HTTP 200 headers.
        await pubsub.subscribe(channel)
        async with SessionLocal() as session:
            order = await fetch_tracking_order(session, order_id)
        if order is None:
            raise AppError(404, "NOT_FOUND", "Order not found")
        rider_pos = await get_rider_position(redis, order["rider_id"])
    except RedisError as exc:
        try:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()
        except Exception:
            pass
        raise AppError(
            503, "SERVICE_UNAVAILABLE", "Tracking is temporarily unavailable"
        ) from exc
    except Exception:
        try:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()
        except Exception:
            pass
        raise
    return StreamingResponse(
        tracking_stream(order_id, redis, pubsub, order, rider_pos),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
