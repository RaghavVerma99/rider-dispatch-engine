import asyncio
import uuid

import pytest

from tests.conftest import ADMIN_EMAIL, ADMIN_PASSWORD
from tests.helpers import auth, pay_order, place_order, register, set_status


async def _setup(client):
    customer = await register(client, "customer")
    restaurant = await register(client, "restaurant", lat=28.47, lng=77.50)
    return customer, restaurant


@pytest.mark.asyncio
async def test_create_and_get_order_shape_and_ownership(client, db):
    customer, restaurant = await _setup(client)
    other_customer = await register(client, "customer")
    rider = await register(client, "rider", lat=28.47, lng=77.50)
    admin = await client.post(
        "/api/auth/login", json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD}
    )
    admin_token = admin.json()["token"]

    r, body, key = await place_order(
        client,
        customer["token"],
        restaurant["id"],
        items=[{"name": "Biryani", "qty": 2, "price": 25000}],
    )
    assert r.status_code == 201, r.text
    order = r.json()
    assert set(order) == {
        "id",
        "status",
        "total",
        "payment_status",
        "customer_id",
        "restaurant_id",
        "rider_id",
        "items",
        "delivery",
        "created_at",
    }
    assert order["status"] == "PLACED"
    assert order["total"] == 50000
    assert order["payment_status"] == "PENDING"
    assert order["customer_id"] == customer["id"]
    assert order["restaurant_id"] == restaurant["id"]
    assert order["rider_id"] is None
    assert order["items"] == [{"name": "Biryani", "qty": 2, "price": 25000}]
    assert order["delivery"] == {"lat": 28.47, "lng": 77.5}

    # owner customer, restaurant and admin can read
    for token in (customer["token"], restaurant["token"], admin_token):
        g = await client.get(f"/api/orders/{order['id']}", headers=auth(token))
        assert g.status_code == 200, g.text
        assert g.json()["id"] == order["id"]

    # other customer and unassigned rider get 403
    for token in (other_customer["token"], rider["token"]):
        g = await client.get(f"/api/orders/{order['id']}", headers=auth(token))
        assert g.status_code == 403
        assert g.json()["error"]["code"] == "FORBIDDEN"

    # missing / bad token
    g = await client.get(f"/api/orders/{order['id']}")
    assert g.status_code == 401
    assert g.json()["error"]["code"] == "UNAUTHENTICATED"
    g = await client.get(f"/api/orders/{order['id']}", headers=auth("not-a-token"))
    assert g.status_code == 401
    assert g.json()["error"]["code"] == "UNAUTHENTICATED"

    # unknown order
    g = await client.get(f"/api/orders/{uuid.uuid4()}", headers=auth(customer["token"]))
    assert g.status_code == 404
    assert g.json()["error"]["code"] == "NOT_FOUND"

    # wrong role cannot create
    r = await client.post(
        "/api/orders",
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "X", "qty": 1, "price": 100}],
            "delivery": {"lat": 28.47, "lng": 77.5},
        },
        headers={**auth(restaurant["token"]), "Idempotency-Key": "k"},
    )
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_idempotent_order_creation_twenty_parallel(client, db):
    customer, restaurant = await _setup(client)
    key = "same-key-123"
    body = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Biryani", "qty": 1, "price": 25000}],
        "delivery": {"lat": 28.47, "lng": 77.5},
    }

    async def call():
        return await client.post(
            "/api/orders",
            json=body,
            headers={**auth(customer["token"]), "Idempotency-Key": key},
        )

    responses = await asyncio.gather(*[call() for _ in range(20)])
    assert all(r.status_code == 201 for r in responses), [r.text for r in responses]
    ids = {r.json()["id"] for r in responses}
    assert len(ids) == 1
    count = await db.fetchval("SELECT count(*) FROM orders")
    assert count == 1

    # same key, different request -> 422
    r, _, _ = await place_order(
        client,
        customer["token"],
        restaurant["id"],
        key=key,
        items=[{"name": "Other", "qty": 1, "price": 100}],
    )
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"

    # same key for another customer is separate
    other = await register(client, "customer")
    r2, _, _ = await place_order(
        client,
        other["token"],
        restaurant["id"],
        key=key,
        items=[{"name": "Other", "qty": 1, "price": 100}],
    )
    assert r2.status_code == 201
    assert r2.json()["id"] != next(iter(ids))

    # missing header -> 422 standard shape
    r3 = await client.post(
        "/api/orders", json=body, headers=auth(customer["token"])
    )
    assert r3.status_code == 422
    assert r3.json()["error"]["code"] == "VALIDATION_ERROR"


@pytest.mark.asyncio
async def test_state_machine_and_payment_gate(client, db, redis):
    customer, restaurant = await _setup(client)
    order_r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = order_r.json()
    oid = order["id"]

    # unpaid accept -> PAYMENT_REQUIRED
    r = await set_status(client, restaurant["token"], oid, "ACCEPTED")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # wrong role
    r = await set_status(client, customer["token"], oid, "ACCEPTED")
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "FORBIDDEN"

    # pay
    r, payload, _ = await pay_order(client, oid, order["total"])
    assert r.status_code == 200
    assert r.json()["status"] == "ok"

    # restaurant accepts
    r = await set_status(client, restaurant["token"], oid, "ACCEPTED")
    assert r.status_code == 200
    assert r.json()["status"] == "ACCEPTED"
    # repeat accept -> illegal transition
    r = await set_status(client, restaurant["token"], oid, "ACCEPTED")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "ILLEGAL_TRANSITION"

    # cannot deliver directly
    r = await set_status(client, restaurant["token"], oid, "READY")
    assert r.status_code == 200
    assert r.json()["status"] == "READY"
    r = await set_status(client, restaurant["token"], oid, "READY")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "ILLEGAL_TRANSITION"

    # READY enqueued a dispatch job (requests only enqueue)
    assert await redis.xlen("dispatch:jobs") >= 1

    # customer cannot cancel after READY
    r = await set_status(client, customer["token"], oid, "CANCELLED")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "ILLEGAL_TRANSITION"

    # restaurant cancels before pickup
    r = await set_status(client, restaurant["token"], oid, "CANCELLED")
    assert r.status_code == 200
    assert r.json()["status"] == "CANCELLED"
    # cannot leave cancelled
    r = await set_status(client, restaurant["token"], oid, "CANCELLED")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "ILLEGAL_TRANSITION"

    # customer can cancel from PLACED and ACCEPTED
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    oid2 = r.json()["id"]
    r = await set_status(client, customer["token"], oid2, "CANCELLED")
    assert r.status_code == 200
    assert r.json()["status"] == "CANCELLED"

    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    oid3 = r.json()["id"]
    await pay_order(client, oid3, r.json()["total"])
    await set_status(client, restaurant["token"], oid3, "ACCEPTED")
    r = await set_status(client, customer["token"], oid3, "CANCELLED")
    assert r.status_code == 200
    assert r.json()["status"] == "CANCELLED"

    # status events recorded
    events = await db.fetch(
        "SELECT data->>'status' AS status FROM order_events WHERE order_id = $1 AND type='status' ORDER BY id",
        __import__("uuid").UUID(oid),
    )
    assert [e["status"] for e in events] == ["ACCEPTED", "READY", "CANCELLED"]


@pytest.mark.asyncio
async def test_webhook_forged_stale_duplicate_and_amount_mismatch(client, db):
    customer, restaurant = await _setup(client)
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    oid = order["id"]

    # forged signature
    r, _, _ = await pay_order(client, oid, order["total"], sig="0" * 64)
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "BAD_SIGNATURE"

    # missing signature
    raw = b'{"id":"evt_x","type":"payment.succeeded","data":{"order_id":"' + oid.encode() + b'","amount":25000}}'
    r = await client.post("/api/payments/webhook", content=raw)
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "BAD_SIGNATURE"

    # stale timestamp with valid HMAC
    r, _, _ = await pay_order(client, oid, order["total"], t=1)
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "STALE_SIGNATURE"

    # wrong amount -> 422 and rollback (event stored nothing, order still pending)
    r, payload, _ = await pay_order(client, oid, order["total"] + 1, event_id="evt_mismatch")
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "AMOUNT_MISMATCH"
    stored = await db.fetchval("SELECT count(*) FROM webhook_events WHERE id='evt_mismatch'")
    assert stored == 0
    status = await db.fetchval("SELECT payment_status FROM orders WHERE id=$1", __import__("uuid").UUID(oid))
    assert status == "PENDING"

    # valid payment
    r, payload, raw = await pay_order(client, oid, order["total"], event_id="evt_1")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"
    status = await db.fetchval("SELECT payment_status FROM orders WHERE id=$1", __import__("uuid").UUID(oid))
    assert status == "PAID"

    # repeat has no effect
    r, _, _ = await pay_order(client, oid, order["total"], event_id="evt_1")
    assert r.status_code == 200
    assert r.json()["status"] == "duplicate"
    payment_events = await db.fetchval(
        "SELECT count(*) FROM order_events WHERE order_id=$1 AND type='payment'",
        __import__("uuid").UUID(oid),
    )
    assert payment_events == 1

    # unknown order
    r, _, _ = await pay_order(client, str(uuid.uuid4()), 100, event_id="evt_unknown")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "NOT_FOUND"
