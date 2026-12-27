import uuid

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.auth.deps import Actor
from app.orders.service import update_order_status
from app.payments.service import PaymentData, PaymentEvent, process_payment_event
from app.riders.service import accept_offer
from tests.conftest import DB_URL
from tests.helpers import eval_actors, pay_order, place_order, set_status


class FailingRedis:
    async def publish(self, *args, **kwargs):
        raise RedisConnectionError("redis is down")

    async def xadd(self, *args, **kwargs):
        raise RedisConnectionError("redis is down")


@pytest.mark.asyncio
async def test_accept_succeeds_when_redis_publish_fails_after_commit(client, db):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]

    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    pay, _, _ = await pay_order(client, order["id"], order["total"])
    assert pay.status_code == 200
    for status in ("ACCEPTED", "READY"):
        s = await set_status(client, restaurant["token"], order["id"], status)
        assert s.status_code == 200, s.text

    offer_id = uuid.uuid4()
    await db.execute(
        """
        INSERT INTO offers (id, order_id, rider_id, round, status, expires_at)
        VALUES ($1, $2, $3, 0, 'pending', now() + interval '30 seconds')
        """,
        offer_id,
        uuid.UUID(order["id"]),
        uuid.UUID(rider["id"]),
    )
    await db.execute(
        "UPDATE riders SET load = 1 WHERE actor_id = $1", uuid.UUID(rider["id"])
    )

    engine = create_async_engine(DB_URL)
    try:
        session_factory = async_sessionmaker(engine, expire_on_commit=False)
        async with session_factory() as session:
            response = await accept_offer(
                session,
                FailingRedis(),
                rider_id=uuid.UUID(rider["id"]),
                offer_id=offer_id,
            )
    finally:
        await engine.dispose()

    assert response == {
        "offer_id": str(offer_id),
        "order_id": order["id"],
        "status": "accepted",
    }
    row = await db.fetchrow(
        "SELECT status, rider_id, load FROM orders o JOIN riders r ON r.actor_id = $2 WHERE o.id = $1",
        uuid.UUID(order["id"]),
        uuid.UUID(rider["id"]),
    )
    assert row["status"] == "READY"
    assert str(row["rider_id"]) == rider["id"]
    assert row["load"] == 1
    offer_status = await db.fetchval(
        "SELECT status FROM offers WHERE id = $1", offer_id
    )
    assert offer_status == "accepted"


@pytest.mark.asyncio
async def test_status_transitions_succeed_when_redis_side_effects_fail(client, db):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]

    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    oid = uuid.UUID(order["id"])
    pay, _, _ = await pay_order(client, order["id"], order["total"])
    assert pay.status_code == 200
    accepted = await set_status(
        client, restaurant["token"], order["id"], "ACCEPTED"
    )
    assert accepted.status_code == 200, accepted.text

    engine = create_async_engine(DB_URL)
    try:
        session_factory = async_sessionmaker(engine, expire_on_commit=False)
        async with session_factory() as session:
            ready = await update_order_status(
                session,
                FailingRedis(),
                order_id=oid,
                actor=Actor(id=uuid.UUID(restaurant["id"]), role="restaurant"),
                target_status="READY",
            )
        assert ready["status"] == "READY"
        row = await db.fetchrow(
            "SELECT status, next_dispatch_at FROM orders WHERE id = $1", oid
        )
        assert row["status"] == "READY"
        assert row["next_dispatch_at"] is not None

        await db.execute(
            "UPDATE orders SET status = 'PICKED_UP', rider_id = $2 WHERE id = $1",
            oid,
            uuid.UUID(rider["id"]),
        )
        await db.execute(
            "UPDATE riders SET load = 1 WHERE actor_id = $1",
            uuid.UUID(rider["id"]),
        )
        async with session_factory() as session:
            delivered = await update_order_status(
                session,
                FailingRedis(),
                order_id=oid,
                actor=Actor(id=uuid.UUID(rider["id"]), role="rider"),
                target_status="DELIVERED",
            )
    finally:
        await engine.dispose()

    assert delivered["status"] == "DELIVERED"
    status = await db.fetchval("SELECT status FROM orders WHERE id = $1", oid)
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    assert status == "DELIVERED"
    assert load == 0


@pytest.mark.asyncio
async def test_payment_succeeds_when_redis_publish_fails_after_commit(client, db):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    oid = uuid.UUID(order["id"])
    event = PaymentEvent(
        id=f"evt_{uuid.uuid4().hex[:12]}",
        type="payment.succeeded",
        data=PaymentData(order_id=oid, amount=order["total"]),
    )

    engine = create_async_engine(DB_URL)
    try:
        session_factory = async_sessionmaker(engine, expire_on_commit=False)
        async with session_factory() as session:
            response = await process_payment_event(session, FailingRedis(), event)
    finally:
        await engine.dispose()

    assert response == {"status": "ok"}
    row = await db.fetchrow(
        "SELECT payment_status FROM orders WHERE id = $1", oid
    )
    assert row["payment_status"] == "PAID"
    count = await db.fetchval(
        "SELECT count(*) FROM webhook_events WHERE id = $1", event.id
    )
    assert count == 1
