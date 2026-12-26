import asyncio
import time
import uuid

import pytest

from tests.helpers import (
    auth,
    eval_actors,
    make_ready_order,
    pay_order,
    ping,
    place_order,
    register,
    set_status,
    wait_for,
)


async def _ready_order(client, actors, customer_index=0, restaurant_index=0):
    customer = actors["customers"][customer_index]
    restaurant = actors["restaurants"][restaurant_index]
    r, _, _ = await place_order(
        client, customer["token"], restaurant["id"], key=uuid.uuid4().hex
    )
    assert r.status_code == 201, r.text
    order = r.json()
    pay, _, _ = await pay_order(client, order["id"], order["total"])
    assert pay.status_code == 200, pay.text
    acc = await set_status(client, restaurant["token"], order["id"], "ACCEPTED")
    assert acc.status_code == 200, acc.text
    ready = await set_status(client, restaurant["token"], order["id"], "READY")
    assert ready.status_code == 200, ready.text
    return order


@pytest.mark.asyncio
async def test_location_ping_writes_redis_not_postgres(client, db, redis):
    actors = await eval_actors(client, riders=1, restaurants=1, customers=1)
    rider = actors["riders"][0]
    other_rider = (await register(client, "rider", lat=28.47, lng=77.5))
    customer = actors["customers"][0]

    started = time.perf_counter()
    await ping(client, rider, lat=28.60, lng=77.60)
    elapsed = time.perf_counter() - started
    assert elapsed < 1.0

    pos = await redis.geopos("geo:riders", rider["id"])
    assert pos and pos[0] is not None
    assert float(pos[0][0]) == pytest.approx(77.60, abs=1e-3)
    assert float(pos[0][1]) == pytest.approx(28.60, abs=1e-3)
    assert await redis.zscore("riders:last_seen", rider["id"]) is not None

    # Postgres coordinates are untouched: positions live only in Redis.
    row = await db.fetchrow(
        "SELECT lat, lng FROM actors WHERE id = $1", uuid.UUID(rider["id"])
    )
    assert row["lat"] == pytest.approx(28.47)
    assert row["lng"] == pytest.approx(77.50)

    # Ownership and role checks.
    r = await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 28.5, "lng": 77.5},
        headers=auth(other_rider["token"]),
    )
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "FORBIDDEN"
    r = await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 28.5, "lng": 77.5},
        headers=auth(customer["token"]),
    )
    assert r.status_code == 403
    r = await client.post(
        f"/api/riders/{rider['id']}/location",
        json={"lat": 999, "lng": 77.5},
        headers=auth(rider["token"]),
    )
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_offline_rider_is_not_offered_and_returns_after_ping(client, db, redis):
    actors = await eval_actors(client, riders=1, restaurants=1, customers=1, rider_capacity=1)
    rider = actors["riders"][0]
    await ping(client, rider)
    # Simulate silence over 60 seconds while still present in GEO.
    await redis.zadd("riders:last_seen", {rider["id"]: time.time() - 120})

    order = await _ready_order(client, actors)
    await asyncio.sleep(1.5)

    offers = await client.get(
        f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])
    )
    assert offers.status_code == 200
    assert offers.json() == {"offers": []}
    count = await db.fetchval(
        "SELECT count(*) FROM offers WHERE order_id = $1", uuid.UUID(order["id"])
    )
    assert count == 0
    row = await db.fetchrow(
        "SELECT status, rider_id FROM orders WHERE id = $1", uuid.UUID(order["id"])
    )
    assert row["status"] == "READY"
    assert row["rider_id"] is None

    # Sweeper removes the silent rider from GEO.
    async def removed():
        p = await redis.geopos("geo:riders", rider["id"])
        return p == [None] or p == []

    assert await wait_for(removed, timeout=4.0)

    # Fresh ping makes the rider eligible again; retry finds the order.
    await ping(client, rider)

    async def rider_offers_nonempty():
        r = await client.get(
            f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])
        )
        if r.status_code != 200:
            return None
        offers = r.json()["offers"]
        return offers if offers else None

    offer = await wait_for(rider_offers_nonempty, timeout=8.0)
    assert offer


@pytest.mark.asyncio
async def test_offer_accept_expiry_fallback_and_delivery_release(client, db, redis):
    actors = await eval_actors(
        client,
        riders=2,
        restaurants=1,
        customers=1,
        near={"lat": 28.47, "lng": 77.50},
        rider_capacity=1,
    )
    rider1, rider2 = actors["riders"]
    await ping(client, rider1, lat=28.4702, lng=77.50)  # closer
    await ping(client, rider2, lat=28.4800, lng=77.50)

    order = await _ready_order(client, actors)
    oid = uuid.UUID(order["id"])

    async def rider_offers(rider):
        r = await client.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"]))
        assert r.status_code == 200
        return r.json()["offers"]

    offers1 = await wait_for(
        lambda: _non_empty(rider_offers(rider1)), timeout=6.0
    )
    assert offers1, "nearest rider should receive the offer"
    offers2 = await rider_offers(rider2)
    assert offers2 == []
    offer = offers1[0]
    assert set(offer) == {"offer_id", "order_id"}
    assert offer["order_id"] == order["id"]

    # Slot is reserved at offer creation; expiry is ~30s on the DB clock.
    loads = await db.fetch(
        "SELECT actor_id, load, capacity FROM riders ORDER BY actor_id"
    )
    by_id = {str(r["actor_id"]): r for r in loads}
    assert by_id[rider1["id"]]["load"] == 1
    assert by_id[rider2["id"]]["load"] == 0
    offer_row = await db.fetchrow(
        "SELECT status, round, extract(epoch FROM (expires_at - now())) AS remaining FROM offers WHERE id = $1",
        uuid.UUID(offer["offer_id"]),
    )
    assert offer_row["status"] == "pending"
    assert 20 <= float(offer_row["remaining"]) <= 35

    # Expire the offer in the DB, then accepting it must fail with 409 OFFER_EXPIRED.
    await db.execute(
        "UPDATE offers SET expires_at = now() - interval '1 second' WHERE id = $1",
        uuid.UUID(offer["offer_id"]),
    )
    acc = await client.post(
        f"/api/riders/{rider1['id']}/offers/{offer['offer_id']}/accept",
        headers=auth(rider1["token"]),
    )
    assert acc.status_code == 409
    assert acc.json()["error"]["code"] == "OFFER_EXPIRED"

    # Sweeper releases the slot and dispatches to the next rider in the same round.
    offers2 = await wait_for(lambda: _non_empty(rider_offers(rider2)), timeout=6.0)
    assert offers2
    assert offers2[0]["order_id"] == order["id"]
    assert offers2[0]["offer_id"] != offer["offer_id"]
    old = await db.fetchrow(
        "SELECT status FROM offers WHERE id = $1", uuid.UUID(offer["offer_id"])
    )
    assert old["status"] == "expired"
    new_offer = await db.fetchrow(
        "SELECT round, status FROM offers WHERE id = $1", uuid.UUID(offers2[0]["offer_id"])
    )
    assert new_offer["round"] == 0
    assert new_offer["status"] == "pending"
    loads = await db.fetch("SELECT actor_id, load FROM riders")
    by_id = {str(r["actor_id"]): r["load"] for r in loads}
    assert by_id[rider1["id"]] == 0
    assert by_id[rider2["id"]] == 1

    # Accept: conditional update on DB clock, order assigned to rider2.
    acc = await client.post(
        f"/api/riders/{rider2['id']}/offers/{offers2[0]['offer_id']}/accept",
        headers=auth(rider2["token"]),
    )
    assert acc.status_code == 200, acc.text
    assert acc.json() == {
        "offer_id": offers2[0]["offer_id"],
        "order_id": order["id"],
        "status": "accepted",
    }
    # Repeat accept by same rider is idempotent.
    acc_again = await client.post(
        f"/api/riders/{rider2['id']}/offers/{offers2[0]['offer_id']}/accept",
        headers=auth(rider2["token"]),
    )
    assert acc_again.status_code == 200
    assert acc_again.json() == acc.json()

    order_row = await db.fetchrow(
        "SELECT status, rider_id FROM orders WHERE id = $1", oid
    )
    assert order_row["status"] == "READY"
    assert str(order_row["rider_id"]) == rider2["id"]
    assert await rider_offers(rider2) == []

    # Wrong rider cannot accept someone else's offer.
    wrong = await client.post(
        f"/api/riders/{rider1['id']}/offers/{offers2[0]['offer_id']}/accept",
        headers=auth(rider1["token"]),
    )
    assert wrong.status_code == 403

    # Assigned rider picks up and delivers; slot releases exactly once.
    r = await set_status(client, rider2["token"], order["id"], "PICKED_UP")
    assert r.status_code == 200 and r.json()["status"] == "PICKED_UP"
    r = await set_status(client, rider2["token"], order["id"], "DELIVERED")
    assert r.status_code == 200 and r.json()["status"] == "DELIVERED"
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider2["id"])
    )
    assert load == 0
    r = await set_status(client, rider2["token"], order["id"], "DELIVERED")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "ILLEGAL_TRANSITION"
    load = await db.fetchval(
        "SELECT load FROM riders WHERE actor_id = $1", uuid.UUID(rider2["id"])
    )
    assert load == 0


async def _non_empty(coro_or_value):
    value = await coro_or_value
    return value if value else None


@pytest.mark.asyncio
async def test_round_increments_after_all_candidates_offered(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    await ping(client, rider)
    order = await _ready_order(client, actors)
    oid = uuid.UUID(order["id"])

    async def offers():
        r = await client.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"]))
        return r.json()["offers"]

    first = await wait_for(lambda: _non_empty(offers()), timeout=6.0)
    assert first
    first_offer_id = uuid.UUID(first[0]["offer_id"])
    await db.execute(
        "UPDATE offers SET expires_at = now() - interval '1 second' WHERE id = $1",
        first_offer_id,
    )

    async def round_advanced():
        value = await db.fetchval("SELECT dispatch_round FROM orders WHERE id = $1", oid)
        return value if value >= 1 else None

    assert await wait_for(round_advanced, timeout=6.0) >= 1
    # After the 3 s retry delay a new round offers the same rider again.
    second = await wait_for(lambda: _non_empty(offers()), timeout=8.0)
    assert second
    second_row = await db.fetchrow(
        "SELECT round FROM offers WHERE id = $1", uuid.UUID(second[0]["offer_id"])
    )
    assert second_row["round"] == 1
