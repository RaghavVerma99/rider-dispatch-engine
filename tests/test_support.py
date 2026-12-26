import json
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest

from app.support.service import answer_is_grounded
from tests.conftest import ADMIN_EMAIL, ADMIN_PASSWORD, _run_server
from tests.helpers import (
    auth,
    eval_actors,
    pay_order,
    ping,
    place_order,
    register,
    set_status,
    wait_for,
)


async def _admin_token(client):
    r = await client.post(
        "/api/auth/login", json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD}
    )
    assert r.status_code == 200, r.text
    return r.json()["token"]


@pytest.mark.asyncio
async def test_support_answer_status_matches_database_without_llm(client, db):
    actors = await eval_actors(client, riders=1, restaurants=1, customers=1)
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    other = await register(client, "customer")

    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    oid = uuid.UUID(order["id"])

    ask = await client.post(
        "/api/support/ask",
        json={"question": "Where is my order?", "order_id": order["id"]},
        headers=auth(customer["token"]),
    )
    assert ask.status_code == 200, ask.text
    body = ask.json()
    assert set(body) == {"answer", "facts", "delay_reason"}
    assert body["delay_reason"] == "PAYMENT_PENDING"
    assert body["facts"]["status"] == "PLACED"
    assert body["facts"]["payment_status"] == "PENDING"
    assert body["facts"]["order_id"] == order["id"]
    assert body["facts"]["total"] == 25000
    assert "PLACED" in body["answer"]
    assert "PAID" not in body["answer"].replace("Payment is PENDING", "")

    # Without order_id the latest open order is resolved for this customer.
    ask_latest = await client.post(
        "/api/support/ask",
        json={"question": "What is happening?"},
        headers=auth(customer["token"]),
    )
    assert ask_latest.status_code == 200
    assert ask_latest.json()["facts"]["order_id"] == order["id"]

    # Pay -> status fact and delay reason update from the database.
    pay, _, _ = await pay_order(client, order["id"], order["total"])
    assert pay.status_code == 200
    await db.execute(
        "UPDATE orders SET created_at = now() - interval '4 minutes' WHERE id = $1", oid
    )
    ask2 = await client.post(
        "/api/support/ask",
        json={"question": "Why is it late?", "order_id": order["id"]},
        headers=auth(customer["token"]),
    )
    assert ask2.status_code == 200, ask2.text
    body2 = ask2.json()
    assert body2["facts"]["status"] == "PLACED"
    assert body2["facts"]["payment_status"] == "PAID"
    assert body2["delay_reason"] == "RESTAURANT_SLOW"
    assert "PLACED" in body2["answer"]

    # Restaurant accepts; status in answer follows the DB again.
    acc = await set_status(client, restaurant["token"], order["id"], "ACCEPTED")
    assert acc.status_code == 200
    ask3 = await client.post(
        "/api/support/ask",
        json={"question": "Status now?"},
        headers=auth(customer["token"]),
    )
    assert ask3.status_code == 200
    body3 = ask3.json()
    assert body3["facts"]["status"] == "ACCEPTED"
    assert "ACCEPTED" in body3["answer"]
    assert body3["delay_reason"] == "ON_TIME"

    # Ownership: another customer cannot ask about this order.
    forbidden = await client.post(
        "/api/support/ask",
        json={"question": "Where?", "order_id": order["id"]},
        headers=auth(other["token"]),
    )
    assert forbidden.status_code == 404
    assert forbidden.json()["error"]["code"] == "NOT_FOUND"

    # Wrong role rejected.
    rider = actors["riders"][0]
    r = await client.post(
        "/api/support/ask",
        json={"question": "Where?"},
        headers=auth(rider["token"]),
    )
    assert r.status_code == 403

    # Validation error uses standard shape.
    r = await client.post(
        "/api/support/ask", json={"question": ""}, headers=auth(customer["token"])
    )
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "VALIDATION_ERROR"

    # Grounding check: only the real status is allowed in LLM wording.
    assert answer_is_grounded("Your order is ACCEPTED.", "ACCEPTED")
    assert not answer_is_grounded("Your order is DELIVERED.", "ACCEPTED")
    assert not answer_is_grounded("It is ACCEPTED or CANCELLED.", "ACCEPTED")


async def _insert_expired_offers(db, order_id, rider_id, count):
    for i in range(count):
        await db.execute(
            """
            INSERT INTO offers (id, order_id, rider_id, round, status, expires_at)
            VALUES ($1, $2, $3, $4, 'expired', now() - interval '1 minute')
            """,
            uuid.uuid4(),
            uuid.UUID(order_id),
            uuid.UUID(rider_id),
            i,
        )


@pytest.mark.asyncio
async def test_admin_delays_classification_rules(client, db):
    actors = await eval_actors(
        client, riders=3, restaurants=1, customers=1, rider_capacity=2
    )
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    r1, r2, r3 = actors["riders"]
    admin_token = await _admin_token(client)

    # 1) PAYMENT_PENDING
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    payment_pending = r.json()

    # 2) RESTAURANT_SLOW: PLACED paid over 3 min
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    restaurant_slow_placed = r.json()
    pay, _, _ = await pay_order(
        client, restaurant_slow_placed["id"], restaurant_slow_placed["total"]
    )
    assert pay.status_code == 200
    await db.execute(
        "UPDATE orders SET created_at = now() - interval '4 minutes' WHERE id = $1",
        uuid.UUID(restaurant_slow_placed["id"]),
    )

    # 3) RESTAURANT_SLOW: ACCEPTED past prep time
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    restaurant_slow_accepted = r.json()
    await pay_order(client, restaurant_slow_accepted["id"], restaurant_slow_accepted["total"])
    await set_status(client, restaurant["token"], restaurant_slow_accepted["id"], "ACCEPTED")
    await db.execute(
        "UPDATE orders SET accepted_at = now() - interval '20 minutes' WHERE id = $1",
        uuid.UUID(restaurant_slow_accepted["id"]),
    )

    # 4) OFFERS_TIMING_OUT: READY, no rider, >= 2 expired offers
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    offers_timing_out = r.json()
    await pay_order(client, offers_timing_out["id"], offers_timing_out["total"])
    await db.execute(
        """
        UPDATE orders SET status = 'READY', accepted_at = now() - interval '10 minutes',
                          ready_at = now() - interval '10 minutes'
        WHERE id = $1
        """,
        uuid.UUID(offers_timing_out["id"]),
    )
    await _insert_expired_offers(db, offers_timing_out["id"], r1["id"], 2)

    # 5) NO_RIDER_AVAILABLE: READY, no rider, over 60 s, <2 expired offers
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    no_rider = r.json()
    await pay_order(client, no_rider["id"], no_rider["total"])
    await db.execute(
        """
        UPDATE orders SET status = 'READY', accepted_at = now() - interval '2 minutes',
                          ready_at = now() - interval '61 seconds'
        WHERE id = $1
        """,
        uuid.UUID(no_rider["id"]),
    )

    # 6) IN_TRANSIT_SLOW: assigned, ready over 30 min ago
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    in_transit = r.json()
    await pay_order(client, in_transit["id"], in_transit["total"])
    await db.execute(
        """
        UPDATE orders SET status = 'READY', rider_id = $2,
                          accepted_at = now() - interval '40 minutes',
                          ready_at = now() - interval '31 minutes'
        WHERE id = $1
        """,
        uuid.UUID(in_transit["id"]),
        uuid.UUID(r2["id"]),
    )

    # 7) ON_TIME: fresh ACCEPTED
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    on_time = r.json()
    await pay_order(client, on_time["id"], on_time["total"])
    await set_status(client, restaurant["token"], on_time["id"], "ACCEPTED")

    # 8) Closed order must not appear in admin delays.
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    closed = r.json()
    await set_status(client, customer["token"], closed["id"], "CANCELLED")

    resp = await client.get("/api/admin/delays", headers=auth(admin_token))
    assert resp.status_code == 200, resp.text
    delays = {d["order_id"]: d for d in resp.json()["delays"]}
    assert set(delays) == {
        payment_pending["id"],
        restaurant_slow_placed["id"],
        restaurant_slow_accepted["id"],
        offers_timing_out["id"],
        no_rider["id"],
        in_transit["id"],
        on_time["id"],
    }
    assert delays[payment_pending["id"]]["reason"] == "PAYMENT_PENDING"
    assert delays[restaurant_slow_placed["id"]]["reason"] == "RESTAURANT_SLOW"
    assert delays[restaurant_slow_placed["id"]]["minutes"] >= 4
    assert delays[restaurant_slow_accepted["id"]]["reason"] == "RESTAURANT_SLOW"
    assert delays[restaurant_slow_accepted["id"]]["minutes"] >= 20
    assert delays[offers_timing_out["id"]]["reason"] == "OFFERS_TIMING_OUT"
    assert delays[offers_timing_out["id"]]["minutes"] >= 10
    assert delays[no_rider["id"]]["reason"] == "NO_RIDER_AVAILABLE"
    assert delays[no_rider["id"]]["minutes"] >= 1
    assert delays[in_transit["id"]]["reason"] == "IN_TRANSIT_SLOW"
    assert delays[in_transit["id"]]["minutes"] >= 31
    assert delays[on_time["id"]]["reason"] == "ON_TIME"
    assert delays[on_time["id"]]["minutes"] == 0
    for d in delays.values():
        assert set(d) == {"order_id", "status", "reason", "minutes"}
        assert isinstance(d["minutes"], int)

    # Only admin can see delays.
    r = await client.get("/api/admin/delays", headers=auth(customer["token"]))
    assert r.status_code == 403
    r = await client.get("/api/admin/delays")
    assert r.status_code == 401


@pytest.mark.asyncio
async def test_support_never_reads_another_customers_order(client, db):
    actors = await eval_actors(client, riders=1, restaurants=1, customers=1)
    restaurant = actors["restaurants"][0]
    owner = actors["customers"][0]
    other = await register(client, "customer")

    r, _, _ = await place_order(client, owner["token"], restaurant["id"])
    assert r.status_code == 201
    owner_order = r.json()

    # Explicitly asking for another customer's order does not reveal it.
    r = await client.post(
        "/api/support/ask",
        json={"question": "Where is this order?", "order_id": owner_order["id"]},
        headers=auth(other["token"]),
    )
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "NOT_FOUND"

    # Without an order id, the lookup is still scoped to the caller and does not
    # fall back to the other customer's open order.
    r = await client.post(
        "/api/support/ask",
        json={"question": "What is my latest order?"},
        headers=auth(other["token"]),
    )
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "NOT_FOUND"

    other_order = None
    r, _, _ = await place_order(client, other["token"], restaurant["id"])
    assert r.status_code == 201
    other_order = r.json()
    r = await client.post(
        "/api/support/ask",
        json={"question": "What is my latest order?"},
        headers=auth(other["token"]),
    )
    assert r.status_code == 200, r.text
    assert r.json()["facts"]["order_id"] == other_order["id"]
    assert r.json()["facts"]["order_id"] != owner_order["id"]

    # And the owner cannot ask about the other customer's order either.
    r = await client.post(
        "/api/support/ask",
        json={"question": "Where?", "order_id": other_order["id"]},
        headers=auth(owner["token"]),
    )
    assert r.status_code == 404


class _FakeLLM:
    def __init__(self):
        self.answer = ""
        self.delay = 0.0
        self.calls = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                if length:
                    self.rfile.read(length)
                outer.calls += 1
                if outer.delay:
                    time.sleep(outer.delay)
                body = json.dumps(
                    {"choices": [{"message": {"content": outer.answer}}]}
                ).encode("utf-8")
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


@pytest.mark.asyncio
async def test_support_llm_grounding_and_timeout_fallback(db):
    fake = _FakeLLM()
    try:
        with _run_server(
            {"LLM_BASE_URL": fake.base_url, "LLM_MODEL": "fake-model"},
            "test-server-llm.log",
        ) as url:
            async with httpx.AsyncClient(base_url=url, timeout=15.0) as client:
                actors = await eval_actors(
                    client, riders=1, restaurants=1, customers=1
                )
                restaurant = actors["restaurants"][0]
                customer = actors["customers"][0]
                r, _, _ = await place_order(
                    client, customer["token"], restaurant["id"]
                )
                assert r.status_code == 201, r.text
                order = r.json()
                headers = auth(customer["token"])
                payload = {"question": "Where is my order?", "order_id": order["id"]}

                # LLM wording that states a different status is rejected.
                fake.answer = "Your order is DELIVERED."
                ask = await client.post(
                    "/api/support/ask", json=payload, headers=headers
                )
                assert ask.status_code == 200, ask.text
                body = ask.json()
                assert fake.calls == 1
                assert body["facts"]["status"] == "PLACED"
                assert "PLACED" in body["answer"]
                assert "DELIVERED" not in body["answer"]
                assert body["answer"] == (
                    f"Your order {order['id']} is currently PLACED. "
                    "Payment is PENDING. Delay reason: PAYMENT_PENDING."
                )

                # Grounded LLM wording is used as the answer.
                fake.answer = "Order update: it is currently PLACED with payment PENDING."
                ask2 = await client.post(
                    "/api/support/ask", json=payload, headers=headers
                )
                assert ask2.status_code == 200, ask2.text
                assert fake.calls == 2
                assert ask2.json()["answer"] == fake.answer
                assert ask2.json()["facts"]["status"] == "PLACED"

                # Slow LLM (> 5 s) times out and falls back to the template.
                fake.answer = "Your order is PLACED."
                fake.delay = 6.5
                started = time.monotonic()
                ask3 = await client.post(
                    "/api/support/ask", json=payload, headers=headers
                )
                elapsed = time.monotonic() - started
                assert ask3.status_code == 200, ask3.text
                assert 4.5 <= elapsed < 8.0, elapsed
                body3 = ask3.json()
                assert fake.calls == 3
                assert body3["facts"]["status"] == "PLACED"
                assert body3["answer"] == (
                    f"Your order {order['id']} is currently PLACED. "
                    "Payment is PENDING. Delay reason: PAYMENT_PENDING."
                )
    finally:
        fake.close()
