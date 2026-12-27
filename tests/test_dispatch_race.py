import asyncio
import json
import time
import uuid

import pytest

from tests.conftest import _run_server
from tests.helpers import (
    auth,
    eval_actors,
    pay_order,
    ping,
    place_order,
    set_status,
    wait_for,
)


async def _assert_invariants(db):
    """Run the two required SQL checks after every race scenario."""
    # Check 1: no order has more than one accepted offer.
    multi = await db.fetchval(
        """
        SELECT count(*) FROM (
            SELECT order_id FROM offers
            WHERE status = 'accepted'
            GROUP BY order_id
            HAVING count(*) > 1
        ) bad
        """
    )
    assert multi == 0, f"order(s) with two accepted offers: {multi}"

    # Check 2: no rider has two slots for the same order.
    duplicate_slots = await db.fetchval(
        """
        SELECT count(*) FROM (
            SELECT rider_id, order_id
            FROM (
                SELECT rider_id, order_id FROM offers WHERE status = 'pending'
                UNION ALL
                SELECT rider_id, id AS order_id FROM orders
                WHERE rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')
            ) slots
            GROUP BY rider_id, order_id
            HAVING count(*) > 1
        ) bad
        """
    )
    assert duplicate_slots == 0, (
        f"rider(s) with two slots for one order: {duplicate_slots}"
    )

    # Check 3: no rider is over capacity or negative, and load equals pending
    # offers plus active (READY/PICKED_UP) assigned orders.
    bad_load = await db.fetchval(
        "SELECT count(*) FROM riders WHERE load < 0 OR load > capacity"
    )
    assert bad_load == 0, f"rider(s) with invalid load: {bad_load}"

    rows = await db.fetch(
        """
        SELECT r.actor_id, r.load, r.capacity,
               (SELECT count(*) FROM offers f
                WHERE f.rider_id = r.actor_id AND f.status = 'pending') AS pending,
               (SELECT count(*) FROM orders o
                WHERE o.rider_id = r.actor_id
                  AND o.status IN ('READY', 'PICKED_UP')) AS active
        FROM riders r
        """
    )
    for row in rows:
        expected = row["pending"] + row["active"]
        assert row["load"] == expected, (
            f"rider {row['actor_id']} load={row['load']} "
            f"pending={row['pending']} active={row['active']}"
        )


async def _ready_order(client, customer, restaurant):
    r, _, _ = await place_order(
        client, customer["token"], restaurant["id"], key=uuid.uuid4().hex
    )
    assert r.status_code == 201, r.text
    order = r.json()
    pay, _, _ = await pay_order(client, order["id"], order["total"])
    assert pay.status_code == 200, pay.text
    for status in ("ACCEPTED", "READY"):
        s = await set_status(client, restaurant["token"], order["id"], status)
        assert s.status_code == 200, s.text
    return order


async def _rider_offers(client, rider):
    r = await client.get(
        f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])
    )
    if r.status_code != 200:
        return []
    return r.json()["offers"]


async def _wait_for_offer(client, rider, order_id, timeout=8.0):
    async def find():
        offers = await _rider_offers(client, rider)
        for offer in offers:
            if offer["order_id"] == order_id:
                return offer
        return None

    offer = await wait_for(find, timeout=timeout, interval=0.05)
    assert offer, f"no offer for order {order_id}"
    return offer


@pytest.mark.asyncio
async def test_fifty_parallel_accepts_on_one_offer(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    await ping(client, rider)

    order = await _ready_order(client, customer, restaurant)
    offer = await _wait_for_offer(client, rider, order["id"])

    async def accept_once():
        return await client.post(
            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
            headers=auth(rider["token"]),
        )

    responses = await asyncio.gather(*[accept_once() for _ in range(50)])
    assert all(r.status_code == 200 for r in responses), [
        (r.status_code, r.text) for r in responses if r.status_code != 200
    ]
    bodies = [r.json() for r in responses]
    assert all(body == bodies[0] for body in bodies), bodies[:3]
    assert bodies[0] == {
        "offer_id": offer["offer_id"],
        "order_id": order["id"],
        "status": "accepted",
    }

    oid = uuid.UUID(order["id"])
    accepted = await db.fetchval(
        "SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'accepted'", oid
    )
    pending = await db.fetchval(
        "SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'pending'", oid
    )
    row = await db.fetchrow(
        "SELECT status, rider_id FROM orders WHERE id = $1", oid
    )
    assert accepted == 1
    assert pending == 0
    assert row["status"] == "READY"
    assert str(row["rider_id"]) == rider["id"]
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    assert load == 1
    await _assert_invariants(db)


@pytest.mark.asyncio
async def test_300_ready_orders_100_riders_capacity_2_several_workers(
    client, db, redis, base_url
):
    actors = await eval_actors(
        client,
        riders=100,
        restaurants=1,
        customers=1,
        near={"lat": 28.47, "lng": 77.50},
        rider_capacity=2,
    )
    riders = actors["riders"]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]

    # All 100 riders ping inside the 5 km radius.
    await asyncio.gather(
        *[
            ping(
                client,
                rider,
                lat=28.47 + (i % 10) * 0.001,
                lng=77.50 + (i // 10) * 0.001,
            )
            for i, rider in enumerate(riders)
        ]
    )

    order_ids = [uuid.uuid4() for _ in range(300)]
    items = json.dumps([{"name": "Biryani", "qty": 1, "price": 25000}])
    async with db.transaction():
        for oid in order_ids:
            await db.execute(
                """
                INSERT INTO orders (
                    id, customer_id, restaurant_id, status, payment_status,
                    total, items, drop_lat, drop_lng, accepted_at, ready_at, next_dispatch_at
                ) VALUES (
                    $1, $2, $3, 'READY', 'PAID', 25000, $4::jsonb, 28.47, 77.50,
                    now(), now(), now()
                )
                """,
                oid,
                uuid.UUID(customer["id"]),
                uuid.UUID(restaurant["id"]),
                items,
            )

    # Two extra app instances plus the fixture server = three concurrent workers
    # consuming the same Redis stream against the same Postgres database.
    with _run_server({}, "test-server-race-a.log") as _worker_url_a, _run_server(
        {}, "test-server-race-b.log"
    ) as _worker_url_b:
        stop = asyncio.Event()
        accept_successes: dict[str, int] = {}
        errors: list[str] = []

        async def rider_loop(rider):
            h = auth(rider["token"])
            try:
                while not stop.is_set():
                    r = await client.get(
                        f"/api/riders/{rider['id']}/offers", headers=h
                    )
                    if r.status_code != 200:
                        errors.append(f"offers {r.status_code}: {r.text}")
                        await asyncio.sleep(0.05)
                        continue
                    for offer in r.json()["offers"]:
                        a = await client.post(
                            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                            headers=h,
                        )
                        if a.status_code == 200:
                            oid = offer["order_id"]
                            accept_successes[oid] = accept_successes.get(oid, 0) + 1
                        elif a.status_code != 409:
                            errors.append(f"accept {a.status_code}: {a.text}")
                        await asyncio.sleep(0.01)
                    await asyncio.sleep(0.25)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"rider loop: {exc!r}")

        tasks = [asyncio.create_task(rider_loop(rider)) for rider in riders]

        pipe = redis.pipeline()
        for oid in order_ids:
            pipe.xadd(
                "dispatch:jobs",
                {"order_id": str(oid)},
                maxlen=10000,
                approximate=True,
            )
        await pipe.execute()

        async def settled():
            assigned = await db.fetchval(
                "SELECT count(*) FROM orders WHERE status = 'READY' AND rider_id IS NOT NULL"
            )
            accepted = await db.fetchval(
                "SELECT count(*) FROM offers WHERE status = 'accepted'"
            )
            pending = await db.fetchval(
                "SELECT count(*) FROM offers WHERE status = 'pending'"
            )
            return assigned == 100 and accepted == 100 and pending == 0

        ok = await wait_for(settled, timeout=40.0, interval=0.2)
        await asyncio.sleep(0.5)
        stop.set()
        await asyncio.gather(*tasks)

    assert ok, "dispatch did not fill the available capacity slots in time"
    assert not errors, errors[:5]
    assert len(accept_successes) == 100
    assert all(count == 1 for count in accept_successes.values()), accept_successes

    rows = await db.fetch("SELECT actor_id, load, capacity FROM riders")
    assert len(rows) == 100
    for row in rows:
        assert 0 <= row["load"] <= row["capacity"] <= 2
    assert sum(r["load"] for r in rows) == 100
    assert max(r["load"] for r in rows) == 2

    remaining = await db.fetchval(
        "SELECT count(*) FROM orders WHERE status = 'READY' AND rider_id IS NULL"
    )
    assert remaining == 200
    await _assert_invariants(db)


@pytest.mark.asyncio
async def test_accept_after_expiry_returns_409_and_releases_slot_once(
    client, db, redis
):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    await ping(client, rider)

    order = await _ready_order(client, customer, restaurant)
    offer = await _wait_for_offer(client, rider, order["id"])

    # Keep the rider offline after expiry so the retry does not create a new offer.
    await redis.zrem("geo:riders", rider["id"])
    await redis.zadd("riders:last_seen", {rider["id"]: time.time() - 120})

    offer_uuid = uuid.UUID(offer["offer_id"])
    await db.execute(
        "UPDATE offers SET expires_at = now() - interval '1 second' WHERE id = $1",
        offer_uuid,
    )
    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers=auth(rider["token"]),
    )
    assert acc.status_code == 409, acc.text
    assert acc.json()["error"]["code"] == "OFFER_EXPIRED"
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    assert load == 1  # reserved until expiry is processed

    async def expired_and_released():
        row = await db.fetchrow(
            "SELECT status FROM offers WHERE id = $1", offer_uuid
        )
        current_load = await db.fetchval(
            "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
        )
        return row["status"] == "expired" and current_load == 0

    assert await wait_for(expired_and_released, timeout=6.0, interval=0.1)
    # Let a few more sweeper ticks run; the conditional expiry must not decrement again.
    await asyncio.sleep(1.5)

    status = await db.fetchval(
        "SELECT status FROM offers WHERE id = $1", offer_uuid
    )
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    expired_events = await db.fetchval(
        "SELECT count(*) FROM order_events WHERE order_id = $1 AND type = 'offer_expired'",
        uuid.UUID(order["id"]),
    )
    assert status == "expired"
    assert load == 0
    assert expired_events == 1

    # Accepting the expired offer again after the sweeper still returns 409.
    again = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers=auth(rider["token"]),
    )
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "OFFER_EXPIRED"
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    assert load == 0
    await _assert_invariants(db)


@pytest.mark.asyncio
async def test_cancel_racing_accept_releases_slot_once(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    await ping(client, rider)

    seen_accept_outcomes = set()
    for i in range(6):
        order = await _ready_order(client, customer, restaurant)
        offer = await _wait_for_offer(client, rider, order["id"])

        accept_task = client.post(
            f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
            headers=auth(rider["token"]),
        )
        cancel_task = set_status(
            client, restaurant["token"], order["id"], "CANCELLED"
        )
        acc, cancelled = await asyncio.gather(accept_task, cancel_task)

        assert cancelled.status_code == 200, (i, cancelled.status_code, cancelled.text)
        assert acc.status_code in (200, 409), (i, acc.status_code, acc.text)
        if acc.status_code == 409:
            assert acc.json()["error"]["code"] == "OFFER_EXPIRED"
            seen_accept_outcomes.add("cancelled_first")
        else:
            seen_accept_outcomes.add("accepted_first")

        oid = uuid.UUID(order["id"])
        row = await db.fetchrow(
            "SELECT status, rider_id FROM orders WHERE id = $1", oid
        )
        assert row["status"] == "CANCELLED"
        pending = await db.fetchval(
            "SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'pending'", oid
        )
        accepted = await db.fetchval(
            "SELECT count(*) FROM offers WHERE order_id = $1 AND status = 'accepted'", oid
        )
        load = await db.fetchval(
            "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
        )
        assert pending == 0
        assert accepted <= 1
        assert load == 0
        await _assert_invariants(db)

    assert seen_accept_outcomes, "cancel/accept race did not run"


@pytest.mark.asyncio
async def test_delivery_releases_slot_once(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    await ping(client, rider)

    order = await _ready_order(client, customer, restaurant)
    offer = await _wait_for_offer(client, rider, order["id"])
    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
        headers=auth(rider["token"]),
    )
    assert acc.status_code == 200, acc.text
    picked = await set_status(client, rider["token"], order["id"], "PICKED_UP")
    assert picked.status_code == 200, picked.text

    async def deliver_once():
        return await set_status(client, rider["token"], order["id"], "DELIVERED")

    responses = await asyncio.gather(*[deliver_once() for _ in range(10)])
    successes = [r for r in responses if r.status_code == 200]
    conflicts = [r for r in responses if r.status_code == 409]
    assert len(successes) == 1, [(r.status_code, r.text) for r in responses]
    assert len(conflicts) == 9
    for r in conflicts:
        assert r.json()["error"]["code"] == "ILLEGAL_TRANSITION"

    oid = uuid.UUID(order["id"])
    row = await db.fetchrow("SELECT status FROM orders WHERE id = $1", oid)
    assert row["status"] == "DELIVERED"
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    assert load == 0

    another = await deliver_once()
    assert another.status_code == 409
    assert another.json()["error"]["code"] == "ILLEGAL_TRANSITION"
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider["id"])
    )
    assert load == 0
    await _assert_invariants(db)
