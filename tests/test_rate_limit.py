from types import SimpleNamespace

import pytest

from tests.helpers import auth, eval_actors, place_order


@pytest.mark.asyncio
async def test_login_rate_limited_with_retry_after(client, redis, monkeypatch):
    # Keep all attempts in one fixed-window minute even when password hashing
    # makes the test run slowly on CI or a busy developer machine.
    monkeypatch.setattr(
        "app.ratelimit.time",
        SimpleNamespace(time=lambda: 1_750_000_000.0),
    )
    body = {"email": "nobody@test.local", "password": "wrong-password"}
    for _ in range(30):
        r = await client.post("/api/auth/login", json=body)
        assert r.status_code == 401, r.text
    r = await client.post("/api/auth/login", json=body)
    assert r.status_code == 429, r.text
    assert r.json() == {
        "error": {
            "code": "RATE_LIMITED",
            "message": "Too many requests, retry later",
            "details": {"retry_after": int(r.headers["Retry-After"])},
        }
    }
    retry_after = int(r.headers["Retry-After"])
    assert 1 <= retry_after <= 60

    # Another account is not affected.
    r = await client.post(
        "/api/auth/login", json={"email": "other@test.local", "password": "x"}
    )
    assert r.status_code == 401

    keys = await redis.keys("rl:login:*")
    assert keys
    ttl = await redis.ttl(keys[0])
    assert 0 < ttl <= 120


@pytest.mark.asyncio
async def test_support_rate_limited_with_retry_after(client, redis):
    actors = await eval_actors(client, riders=1, restaurants=1, customers=2)
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    other = actors["customers"][1]
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    payload = {"question": "Where is my order?", "order_id": order["id"]}
    for _ in range(30):
        resp = await client.post(
            "/api/support/ask", json=payload, headers=auth(customer["token"])
        )
        assert resp.status_code == 200, resp.text
    resp = await client.post(
        "/api/support/ask", json=payload, headers=auth(customer["token"])
    )
    assert resp.status_code == 429, resp.text
    assert resp.json()["error"]["code"] == "RATE_LIMITED"
    assert 1 <= int(resp.headers["Retry-After"]) <= 60

    # Another customer still gets a normal (not rate-limited) response.
    resp = await client.post(
        "/api/support/ask",
        json={"question": "Where is my order?"},
        headers=auth(other["token"]),
    )
    assert resp.status_code == 404
    keys = await redis.keys("rl:support:*")
    assert keys
