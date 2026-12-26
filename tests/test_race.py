import asyncio
import json
import uuid

import pytest

from tests.helpers import auth, eval_actors, ping, wait_for


@pytest.mark.asyncio
async def test_100_riders_300_orders_no_double_assignment_capacity_respected(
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

    # All 100 riders come online within the 5 km radius.
    await asyncio.gather(
        *[
            ping(client, rider, lat=28.47 + (i % 10) * 0.001, lng=77.50 + (i // 10) * 0.001)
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
                    total, items, drop_lat, drop_lng, ready_at, next_dispatch_at
                ) VALUES ($1, $2, $3, 'READY', 'PAID', 25000, $4::jsonb, 28.47, 77.50, now(), now())
                """,
                oid,
                uuid.UUID(customer["id"]),
                uuid.UUID(restaurant["id"]),
                items,
            )

    stop = asyncio.Event()
    accept_successes: dict[str, int] = {}
    errors: list[str] = []

    async def rider_loop(rider):
        h = auth(rider["token"])
        try:
            while not stop.is_set():
                r = await client.get(f"/api/riders/{rider['id']}/offers", headers=h)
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

    # Enqueue all 300 jobs directly into the dispatch stream.
    pipe = redis.pipeline()
    for oid in order_ids:
        pipe.xadd("dispatch:jobs", {"order_id": str(oid)}, maxlen=10000, approximate=True)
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
        # GEOSEARCH COUNT 50 returns the 50 nearest riders; capacity 2 each => 100 slots.
        return assigned == 100 and accepted == 100 and pending == 0

    ok = await wait_for(settled, timeout=35.0, interval=0.2)
    await asyncio.sleep(0.5)
    stop.set()
    await asyncio.gather(*tasks)

    assert ok, "dispatch did not fill the available capacity slots in time"
    assert not errors, errors[:5]

    # No order got more than one successful accept response.
    assert all(count == 1 for count in accept_successes.values()), accept_successes
    assert len(accept_successes) == 100

    # No double assignment in the database.
    multi = await db.fetch(
        """
        SELECT order_id, count(*) AS c FROM offers
        WHERE status = 'accepted' GROUP BY order_id HAVING count(*) > 1
        """
    )
    assert multi == []
    accepted_total = await db.fetchval("SELECT count(*) FROM offers WHERE status = 'accepted'")
    assert accepted_total == 100
    assigned_total = await db.fetchval("SELECT count(*) FROM orders WHERE rider_id IS NOT NULL")
    assert assigned_total == 100
    mismatched = await db.fetchval(
        """
        SELECT count(*) FROM orders o
        WHERE o.rider_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM offers f
            WHERE f.order_id = o.id AND f.rider_id = o.rider_id AND f.status = 'accepted'
        )
        """
    )
    assert mismatched == 0
    bad_status = await db.fetchval(
        """
        SELECT count(*) FROM orders
        WHERE rider_id IS NOT NULL AND status NOT IN ('READY','PICKED_UP')
        """
    )
    assert bad_status == 0

    # Capacity respected and load matches accepted assignments.
    rows = await db.fetch(
        """
        SELECT r.actor_id, r.load, r.capacity,
               (SELECT count(*) FROM offers f
                WHERE f.rider_id = r.actor_id AND f.status = 'accepted') AS accepted
        FROM riders r
        """
    )
    assert len(rows) == 100
    for row in rows:
        assert 0 <= row["load"] <= row["capacity"] <= 2
        assert row["load"] == row["accepted"]
    assert sum(r["load"] for r in rows) == 100
    assert max(r["load"] for r in rows) == 2

    # Remaining 200 orders stay READY with no rider and no pending offer.
    remaining = await db.fetchval(
        "SELECT count(*) FROM orders WHERE status = 'READY' AND rider_id IS NULL"
    )
    assert remaining == 200
    pending_any = await db.fetchval("SELECT count(*) FROM offers WHERE status = 'pending'")
    assert pending_any == 0
