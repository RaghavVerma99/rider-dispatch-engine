import asyncio
import json
import time
import uuid

import httpx
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from tests.conftest import ADMIN_EMAIL, ADMIN_PASSWORD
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


async def _next_event(lines, timeout=6.0):
    event = None
    data_parts: list[str] = []

    async def read_one():
        nonlocal event, data_parts
        while True:
            try:
                line = await anext(lines)
            except StopAsyncIteration:
                return None
            if line == "":
                if event is not None:
                    payload = json.loads("\n".join(data_parts)) if data_parts else None
                    return event, payload
                continue
            if line.startswith(":"):
                continue
            if line.startswith("event:"):
                event = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_parts.append(line.split(":", 1)[1].strip())

    return await asyncio.wait_for(read_one(), timeout=timeout)


@pytest.mark.asyncio
async def test_sse_snapshot_location_eta_status_and_close(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    await ping(client, rider, lat=28.4701, lng=77.50)

    # Far delivery point so movement changes the ETA clearly.
    r, _, _ = await place_order(
        client,
        customer["token"],
        restaurant["id"],
        delivery={"lat": 28.57, "lng": 77.60},
    )
    assert r.status_code == 201, r.text
    order = r.json()
    pay, _, _ = await pay_order(client, order["id"], order["total"])
    assert pay.status_code == 200
    for status in ("ACCEPTED", "READY"):
        s = await set_status(client, restaurant["token"], order["id"], status)
        assert s.status_code == 200, s.text

    async def rider_offers():
        rr = await client.get(
            f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])
        )
        return rr.json()["offers"] if rr.status_code == 200 else []

    offers = await wait_for(
        lambda: _non_empty(rider_offers()), timeout=6.0
    )
    assert offers
    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
        headers=auth(rider["token"]),
    )
    assert acc.status_code == 200, acc.text
    picked = await set_status(client, rider["token"], order["id"], "PICKED_UP")
    assert picked.status_code == 200, picked.text

    other_customer = await register(client, "customer")
    url = f"/api/orders/{order['id']}/track"

    # Ownership and token handling.
    g = await client.get(url)
    assert g.status_code == 401
    assert g.json()["error"]["code"] == "UNAUTHENTICATED"
    g = await client.get(url, params={"token": other_customer["token"]})
    assert g.status_code == 403
    g = await client.get(url, headers=auth(rider["token"]))
    assert g.status_code == 403
    g = await client.get(url, headers=auth("invalid.token.here"))
    assert g.status_code == 401

    async with client.stream("GET", url, params={"token": customer["token"]}) as resp:
        assert resp.status_code == 200, await resp.aread()
        assert resp.headers["content-type"].startswith("text/event-stream")
        lines = resp.aiter_lines()

        event, snap = await _next_event(lines)
        assert event == "snapshot"
        assert snap["id"] == order["id"]
        assert snap["status"] == "PICKED_UP"
        assert snap["rider_id"] == rider["id"]
        assert snap["estimated"] is False
        assert snap["rider_location"]["lat"] == pytest.approx(28.4701, abs=1e-3)
        assert snap["rider_location"]["lng"] == pytest.approx(77.5, abs=1e-3)
        first_eta = snap["eta_minutes"]
        assert first_eta > 30

        # Rider moves close to the customer; location and updated ETA arrive.
        await ping(client, rider, lat=28.565, lng=77.595)
        event, loc = await _next_event(lines)
        assert event == "location"
        assert loc == {
            "order_id": order["id"],
            "rider_id": rider["id"],
            "lat": 28.565,
            "lng": 77.595,
        }
        event, eta = await _next_event(lines)
        assert event == "eta"
        assert eta["order_id"] == order["id"]
        assert eta["eta_minutes"] < first_eta
        assert eta["estimated"] is False

        # Delivery emits status + eta and then closes the stream.
        delivered = await set_status(client, rider["token"], order["id"], "DELIVERED")
        assert delivered.status_code == 200, delivered.text
        event, status = await _next_event(lines)
        assert event == "status"
        assert status["order_id"] == order["id"]
        assert status["status"] == "DELIVERED"
        event, eta = await _next_event(lines)
        assert event == "eta"
        assert eta["eta_minutes"] == 0.0
        assert eta["eta_reason"] == "ORDER_CLOSED"
        end = await asyncio.wait_for(_drain(lines), timeout=4.0)
        assert end is None


async def _drain(lines):
    async for _line in lines:
        pass
    return None


async def _non_empty(value):
    result = await value
    return result if result else None


@pytest.mark.asyncio
async def test_sse_eta_before_rider_and_cancel_closes(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    r, _, _ = await place_order(
        client,
        customer["token"],
        restaurant["id"],
        delivery={"lat": 28.50, "lng": 77.53},
    )
    assert r.status_code == 201
    order = r.json()
    url = f"/api/orders/{order['id']}/track"

    async with client.stream("GET", url, headers=auth(customer["token"])) as resp:
        assert resp.status_code == 200
        lines = resp.aiter_lines()
        event, snap = await _next_event(lines)
        assert event == "snapshot"
        assert snap["status"] == "PLACED"
        # Open order without a rider still gets an estimated ETA.
        assert snap["estimated"] is True
        assert snap["eta_reason"] == "NO_RIDER_ASSIGNED"
        assert snap["eta_minutes"] > 0
        assert snap["rider_location"] is None

        cancelled = await set_status(client, customer["token"], order["id"], "CANCELLED")
        assert cancelled.status_code == 200
        event, status = await _next_event(lines)
        assert event == "status"
        assert status["status"] == "CANCELLED"
        event, eta = await _next_event(lines)
        assert event == "eta"
        assert eta["eta_minutes"] == 0.0
        assert await asyncio.wait_for(_drain(lines), timeout=4.0) is None


@pytest.mark.asyncio
async def test_sse_heartbeat_and_cleanup_on_disconnect(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    assert r.status_code == 201
    order = r.json()
    url = f"/api/orders/{order['id']}/track"
    channel = f"order:{order['id']}"

    async with httpx.AsyncClient(
        base_url=str(client.base_url), timeout=25.0
    ) as stream_client:
        async with stream_client.stream(
            "GET", url, headers=auth(customer["token"])
        ) as resp:
            assert resp.status_code == 200
            lines = resp.aiter_lines()
            event, snap = await _next_event(lines)
            assert event == "snapshot"
            assert snap["status"] == "PLACED"

            # The generator is subscribed while it is serving.
            subs = await redis.pubsub_numsub(channel)
            assert subs and int(subs[0][1]) >= 1

            # No events arrive, so the 15 s heartbeat keepalive is the next output.
            async def next_keepalive():
                while True:
                    line = await anext(lines)
                    if line.startswith(":"):
                        return line

            keepalive = await asyncio.wait_for(next_keepalive(), timeout=22.0)
            assert "keepalive" in keepalive

    # Closing the HTTP stream cancels the generator and unsubscribes in finally.
    async def unsubscribed():
        value = await redis.pubsub_numsub(channel)
        return not value or int(value[0][1]) == 0

    assert await wait_for(unsubscribed, timeout=5.0, interval=0.1)


@pytest.mark.asyncio
async def test_sse_100_concurrent_streams_do_not_exhaust_api(client, db, redis):
    actors = await eval_actors(
        client, riders=0, restaurants=1, customers=1, rider_capacity=1
    )
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    assert r.status_code == 201
    order = r.json()
    url = f"/api/orders/{order['id']}/track"
    headers = auth(customer["token"])

    release = asyncio.Event()
    snapshots: list[tuple[int, str, dict]] = []
    failures: list[tuple[int, str]] = []

    async def stream_one(index: int):
        try:
            async with httpx.AsyncClient(
                base_url=str(client.base_url), timeout=15.0
            ) as stream_client:
                async with stream_client.stream("GET", url, headers=headers) as resp:
                    if resp.status_code != 200:
                        failures.append((index, f"status {resp.status_code}"))
                        return
                    # Keep the iterator (and therefore the HTTP stream) alive
                    # while the other streams open.
                    lines = resp.aiter_lines()
                    event, payload = await _next_event(lines, timeout=8.0)
                    if event != "snapshot":
                        failures.append((index, f"first event {event}"))
                        return
                    snapshots.append((index, event, payload))
                    await release.wait()
        except Exception as exc:  # noqa: BLE001
            failures.append((index, f"{type(exc).__name__}: {exc}"))

    tasks = [asyncio.create_task(stream_one(i)) for i in range(100)]
    try:
        async def all_open():
            return len(snapshots) + len(failures) >= 100

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not await all_open():
            await asyncio.sleep(0.1)
        assert len(snapshots) == 100, (
            f"only {len(snapshots)}/100 streams delivered snapshot; "
            f"failures={failures[:5]}"
        )
        channel = f"order:{order['id']}"
        subscribers = await redis.pubsub_numsub(channel)
        assert subscribers and int(subscribers[0][1]) == 100, subscribers

        # While 100 streams are open, ordinary API requests must still respond.
        async with httpx.AsyncClient(base_url=str(client.base_url), timeout=5.0) as probe:
            started = time.perf_counter()
            health = await probe.get("/healthz")
            health_elapsed = time.perf_counter() - started
            assert health.status_code == 200, health.text
            assert health_elapsed < 2.0, f"/healthz took {health_elapsed:.2f}s"

            started = time.perf_counter()
            get_order = await probe.get(
                f"/api/orders/{order['id']}", headers=headers
            )
            order_elapsed = time.perf_counter() - started
            assert get_order.status_code == 200, get_order.text
            assert order_elapsed < 2.0, f"GET order took {order_elapsed:.2f}s"
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
    assert not failures, failures[:5]


@pytest.mark.asyncio
async def test_sse_returns_service_error_when_initial_redis_subscribe_fails():
    from app.errors import AppError
    from app.tracking.service import stream_response

    class FailingPubSub:
        async def subscribe(self, channel):
            raise RedisConnectionError("redis unavailable")

        async def unsubscribe(self, channel):
            return None

        async def aclose(self):
            return None

    class FailingRedis:
        def pubsub(self):
            return FailingPubSub()

    with pytest.raises(AppError) as failed:
        await stream_response(uuid.uuid4(), FailingRedis())
    assert failed.value.status_code == 503
    assert failed.value.code == "SERVICE_UNAVAILABLE"

@pytest.mark.asyncio
async def test_admin_can_track_any_order(client, db, redis):
    actors = await eval_actors(
        client, riders=1, restaurants=1, customers=1, rider_capacity=1
    )
    restaurant = actors["restaurants"][0]
    customer = actors["customers"][0]
    r, _, _ = await place_order(client, customer["token"], restaurant["id"])
    order = r.json()
    login = await client.post(
        "/api/auth/login", json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD}
    )
    admin_token = login.json()["token"]
    async with client.stream(
        "GET", f"/api/orders/{order['id']}/track", headers=auth(admin_token)
    ) as resp:
        assert resp.status_code == 200
        lines = resp.aiter_lines()
        event, snap = await _next_event(lines)
        assert event == "snapshot"
        assert snap["id"] == order["id"]
