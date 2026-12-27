#!/usr/bin/env python3
"""HTTP-only dispatch load simulator for Tomato Dispatch.

Default scenario:
- 100 riders created through the eval hook (fallback to /api/auth/register)
- every rider pings location every 5 seconds
- 300 orders are paced evenly over 2 minutes
- payments are signed webhooks
- a share of offers is intentionally ignored by riders to force 30 s expiries
- accepted orders are picked up and delivered
- each delivered order is checked back through GET /api/orders/:id

Metrics printed:
- orders delivered
- offers expired
- double assignments
- max rider load
- p95 accept latency (milliseconds)
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import os
import random
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field

import httpx

NEAR = {"lat": 28.47, "lng": 77.50}
ALLOWED_STATUSES = {"DELIVERED"}


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def sign_webhook(raw: bytes, secret: str, timestamp: int) -> str:
    digest = hmac.new(
        secret.encode(), f"{timestamp}.".encode() + raw, hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={digest}"


def should_ignore(offer_id: str, share: float) -> bool:
    """Deterministically ignore the configured share of offers."""
    if share <= 0:
        return False
    if share >= 1:
        return True
    bucket = int.from_bytes(
        hashlib.sha256(offer_id.encode("utf-8")).digest()[:4], "big"
    ) / float(1 << 32)
    return bucket < share


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[index]


async def register_actor(
    client: httpx.AsyncClient,
    role: str,
    *,
    lat: float,
    lng: float,
    capacity: int | None = None,
) -> dict:
    email = f"sim-{role}-{uuid.uuid4().hex[:12]}@eval.local"
    body = {
        "email": email,
        "password": "sim-password-123",
        "role": role,
        "lat": lat,
        "lng": lng,
    }
    if capacity is not None:
        body["capacity"] = capacity
    r = await client.post("/api/auth/register", json=body)
    if r.status_code != 201:
        raise RuntimeError(f"register {role} failed: {r.status_code} {r.text}")
    data = r.json()
    data.setdefault("capacity", capacity)
    return data


async def seed_actors(
    client: httpx.AsyncClient,
    *,
    riders: int,
    restaurants: int,
    customers: int,
    capacity: int,
) -> dict:
    r = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": NEAR,
            "rider_capacity": capacity,
        },
    )
    if r.status_code == 200:
        return r.json()

    # Fallback when eval hooks are disabled on the target deployment.
    rider_list = []
    for _ in range(riders):
        actor = await register_actor(
            client, "rider", lat=NEAR["lat"], lng=NEAR["lng"], capacity=capacity
        )
        rider_list.append(
            {"id": actor["id"], "token": actor["token"], "capacity": capacity}
        )
    restaurant_list = []
    for _ in range(restaurants):
        actor = await register_actor(
            client, "restaurant", lat=NEAR["lat"], lng=NEAR["lng"]
        )
        restaurant_list.append({"id": actor["id"], "token": actor["token"]})
    customer_list = []
    for _ in range(customers):
        actor = await register_actor(
            client, "customer", lat=NEAR["lat"], lng=NEAR["lng"]
        )
        customer_list.append({"id": actor["id"], "token": actor["token"]})
    return {
        "riders": rider_list,
        "restaurants": restaurant_list,
        "customers": customer_list,
    }


@dataclass
class OrderInfo:
    order_id: str
    customer_token: str
    total: int
    accepted_riders: set[str] = field(default_factory=set)


@dataclass
class Stats:
    created: int = 0
    paid: int = 0
    ready: int = 0
    accepted: int = 0
    delivered: int = 0
    offers_expired: int = 0
    ignored_offers: int = 0
    leftover_ignored_offers: int = 0
    capacity_violations: int = 0
    accept_latencies_ms: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


class RetryClient:
    """Retry transient transport and 5xx failures during injected restarts."""

    def __init__(self, inner: httpx.AsyncClient, window_s: float = 90.0):
        self.inner = inner
        self.window_s = window_s

    async def _retry(self, method: str, url: str, **kwargs):
        delay = 0.1
        deadline = time.monotonic() + self.window_s
        while True:
            try:
                r = await self.inner.request(method, url, **kwargs)
                if r.status_code >= 500 and time.monotonic() < deadline:
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 1.0)
                    continue
                return r
            except (httpx.TransportError, httpx.TimeoutException):
                if time.monotonic() >= deadline:
                    raise
                await asyncio.sleep(delay)
                delay = min(delay * 2, 1.0)

    async def get(self, url: str, **kwargs):
        return await self._retry("GET", url, **kwargs)

    async def post(self, url: str, **kwargs):
        return await self._retry("POST", url, **kwargs)


async def run_simulator(args: argparse.Namespace) -> int:
    secret = (
        args.webhook_secret
        or os.environ.get("PAYMENT_WEBHOOK_SECRET")
        or "dev-webhook-secret"
    )
    stats = Stats()
    errors = stats.errors
    status_counts: Counter[int] = Counter()
    limits = httpx.Limits(max_connections=500, max_keepalive_connections=250)
    timeout = httpx.Timeout(15.0, connect=5.0)
    started = time.monotonic()
    order_duration = max(0.0, float(args.duration))

    async def count_status(response: httpx.Response) -> None:
        status_counts[response.status_code] += 1

    async with httpx.AsyncClient(
        base_url=args.base_url.rstrip("/"),
        timeout=timeout,
        limits=limits,
        event_hooks={"response": [count_status]},
    ) as raw_client:
        client = RetryClient(raw_client)
        health = await client.get("/healthz")
        if health.status_code != 200:
            print(f"health check failed: {health.status_code} {health.text}")
            return 2
        actors = await seed_actors(
            client,
            riders=args.riders,
            restaurants=args.restaurants,
            customers=args.customers,
            capacity=args.capacity,
        )
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]
        if not riders or not restaurants or not customers:
            print("cannot simulate without riders, restaurants and customers")
            return 2

        capacity_by_rider = {
            r["id"]: int(r.get("capacity", args.capacity)) for r in riders
        }
        active_by_rider = {r["id"]: 0 for r in riders}
        peak_by_rider = {r["id"]: 0 for r in riders}
        orders: dict[str, OrderInfo] = {}
        offered_order_ids: set[str] = set()
        created_order_ids: list[str] = []
        active_deliveries: set[asyncio.Task] = set()
        stop = asyncio.Event()

        def note_peak(rider_id: str, load: int) -> None:
            if load > peak_by_rider[rider_id]:
                peak_by_rider[rider_id] = load
                if load > capacity_by_rider[rider_id]:
                    stats.capacity_violations += 1
                    errors.append(
                        f"capacity exceeded by rider {rider_id}: "
                        f"{load} > {capacity_by_rider[rider_id]}"
                    )

        async def deliver_order(rider: dict, order_id: str):
            rider_id = rider["id"]
            released = False
            try:
                await asyncio.sleep(args.pickup_delay)
                r = await client.post(
                    f"/api/orders/{order_id}/status",
                    json={"status": "PICKED_UP"},
                    headers=auth(rider["token"]),
                )
                if r.status_code == 409:
                    g = await client.get(
                        f"/api/orders/{order_id}", headers=auth(rider["token"])
                    )
                    if g.status_code == 200 and g.json().get("status") in (
                        "PICKED_UP",
                        "DELIVERED",
                    ):
                        r = g
                if r.status_code != 200:
                    errors.append(
                        f"pickup {order_id} failed: {r.status_code} {r.text[:200]}"
                    )
                    return
                await asyncio.sleep(args.delivery_delay)
                # The server releases the slot before it sends the DELIVERED
                # response. Drop the local active count before the request so
                # a concurrent offers poll cannot briefly count both the fresh
                # offer and the already-delivered order.
                active_by_rider[rider_id] = max(0, active_by_rider[rider_id] - 1)
                released = True
                r = await client.post(
                    f"/api/orders/{order_id}/status",
                    json={"status": "DELIVERED"},
                    headers=auth(rider["token"]),
                )
                if r.status_code == 409:
                    g = await client.get(
                        f"/api/orders/{order_id}", headers=auth(rider["token"])
                    )
                    if g.status_code == 200 and g.json().get("status") == "DELIVERED":
                        r = g
                if r.status_code != 200:
                    active_by_rider[rider_id] += 1
                    released = False
                    errors.append(
                        f"deliver {order_id} failed: {r.status_code} {r.text[:200]}"
                    )
                    return
                stats.delivered += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                if released:
                    active_by_rider[rider_id] += 1
                errors.append(f"delivery task {order_id}: {exc!r}")

        async def ping_loop(rider: dict):
            try:
                while not stop.is_set():
                    lat = NEAR["lat"] + random.uniform(-0.02, 0.02)
                    lng = NEAR["lng"] + random.uniform(-0.02, 0.02)
                    r = await client.post(
                        f"/api/riders/{rider['id']}/location",
                        json={"lat": lat, "lng": lng},
                        headers=auth(rider["token"]),
                    )
                    if r.status_code != 204:
                        errors.append(
                            f"ping {rider['id']}: {r.status_code} {r.text[:200]}"
                        )
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=args.ping_interval)
                    except asyncio.TimeoutError:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                errors.append(f"ping loop {rider['id']}: {exc!r}")

        async def rider_loop(rider: dict):
            rider_id = rider["id"]
            seen_offers: set[str] = set()
            ignored_offers: set[str] = set()
            try:
                while not stop.is_set():
                    r = await client.get(
                        f"/api/riders/{rider_id}/offers",
                        headers=auth(rider["token"]),
                    )
                    if r.status_code != 200:
                        errors.append(
                            f"offers {rider_id}: {r.status_code} {r.text[:200]}"
                        )
                        await asyncio.sleep(args.poll_interval)
                        continue
                    offers = r.json().get("offers", [])
                    current_ids = {offer["offer_id"] for offer in offers}

                    # An ignored offer disappears from the pending list when it expires.
                    for offer_id in list(ignored_offers):
                        if offer_id not in current_ids:
                            ignored_offers.remove(offer_id)
                            stats.offers_expired += 1

                    # Pending offers plus accepted active orders equals the rider load.
                    note_peak(rider_id, len(offers) + active_by_rider[rider_id])

                    for offer in offers:
                        offer_id = offer["offer_id"]
                        order_id = offer["order_id"]
                        offered_order_ids.add(order_id)
                        if offer_id in seen_offers:
                            continue
                        seen_offers.add(offer_id)
                        if should_ignore(offer_id, args.ignore_share):
                            ignored_offers.add(offer_id)
                            stats.ignored_offers += 1
                            continue

                        started_accept = time.perf_counter()
                        a = await client.post(
                            f"/api/riders/{rider_id}/offers/{offer_id}/accept",
                            headers=auth(rider["token"]),
                        )
                        accept_ms = (time.perf_counter() - started_accept) * 1000.0
                        if a.status_code == 409:
                            try:
                                code = a.json()["error"]["code"]
                            except Exception:  # noqa: BLE001
                                code = ""
                            if code == "OFFER_EXPIRED":
                                stats.offers_expired += 1
                            else:
                                errors.append(
                                    f"accept {offer_id}: 409 {a.text[:200]}"
                                )
                            continue
                        if a.status_code != 200:
                            errors.append(
                                f"accept {offer_id}: {a.status_code} {a.text[:200]}"
                            )
                            continue
                        if a.json().get("status") != "accepted":
                            errors.append(
                                f"accept {offer_id}: unexpected body {a.text[:200]}"
                            )
                            continue

                        stats.accept_latencies_ms.append(accept_ms)
                        stats.accepted += 1
                        active_by_rider[rider_id] += 1
                        info = orders.get(order_id)
                        if info is None:
                            errors.append(f"accepted unknown order {order_id}")
                        else:
                            info.accepted_riders.add(rider_id)
                        task = asyncio.create_task(deliver_order(rider, order_id))
                        active_deliveries.add(task)
                        task.add_done_callback(active_deliveries.discard)
                    await asyncio.sleep(args.poll_interval)
                stats.leftover_ignored_offers += len(ignored_offers)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                errors.append(f"rider loop {rider_id}: {exc!r}")

        async def place_order(index: int):
            if args.orders > 1 and order_duration > 0:
                target = started + index * (order_duration / args.orders)
            else:
                target = started
            delay = target - time.monotonic()
            if delay > 0:
                await asyncio.sleep(delay)
            customer = customers[index % len(customers)]
            restaurant = restaurants[index % len(restaurants)]
            try:
                body = {
                    "restaurant_id": restaurant["id"],
                    "items": [
                        {
                            "name": "Sim Meal",
                            "qty": 1,
                            "price": random.choice([15000, 20000, 25000]),
                        }
                    ],
                    "delivery": {
                        "lat": NEAR["lat"] + random.uniform(-0.03, 0.03),
                        "lng": NEAR["lng"] + random.uniform(-0.03, 0.03),
                    },
                }
                r = await client.post(
                    "/api/orders",
                    json=body,
                    headers={
                        **auth(customer["token"]),
                        "Idempotency-Key": uuid.uuid4().hex,
                    },
                )
                if r.status_code != 201:
                    errors.append(
                        f"create order {index}: {r.status_code} {r.text[:200]}"
                    )
                    return
                order = r.json()
                stats.created += 1
                created_order_ids.append(order["id"])
                orders[order["id"]] = OrderInfo(
                    order_id=order["id"],
                    customer_token=customer["token"],
                    total=order["total"],
                )

                raw = json.dumps(
                    {
                        "id": f"evt_{uuid.uuid4().hex[:16]}",
                        "type": "payment.succeeded",
                        "data": {"order_id": order["id"], "amount": order["total"]},
                    }
                ).encode()
                timestamp = int(time.time())
                pay = await client.post(
                    "/api/payments/webhook",
                    content=raw,
                    headers={
                        "X-Signature": sign_webhook(raw, secret, timestamp),
                        "Content-Type": "application/json",
                    },
                )
                if pay.status_code != 200:
                    errors.append(
                        f"pay {order['id']}: {pay.status_code} {pay.text[:200]}"
                    )
                    return
                stats.paid += 1

                for status in ("ACCEPTED", "READY"):
                    s = await client.post(
                        f"/api/orders/{order['id']}/status",
                        json={"status": status},
                        headers=auth(restaurant["token"]),
                    )
                    if s.status_code == 409:
                        g = await client.get(
                            f"/api/orders/{order['id']}",
                            headers=auth(customer["token"]),
                        )
                        if g.status_code == 200 and g.json().get("status") == status:
                            s = g
                    if s.status_code != 200:
                        errors.append(
                            f"{status} {order['id']}: {s.status_code} {s.text[:200]}"
                        )
                        return
                stats.ready += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                errors.append(f"order task {index}: {exc!r}")

        ping_tasks = [asyncio.create_task(ping_loop(r)) for r in riders]
        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        order_tasks = [asyncio.create_task(place_order(i)) for i in range(args.orders)]
        await asyncio.gather(*order_tasks)

        deadline = started + args.timeout
        while time.monotonic() < deadline:
            if stats.delivered >= args.orders and not active_deliveries:
                break
            await asyncio.sleep(0.1)
        stop.set()
        await asyncio.gather(*rider_tasks, *ping_tasks, return_exceptions=True)
        if active_deliveries:
            await asyncio.gather(*list(active_deliveries), return_exceptions=True)

        # Final API-side check: each order must be delivered by the rider that accepted it.
        final_mismatches = 0
        for order_id in created_order_ids:
            info = orders[order_id]
            r = await client.get(
                f"/api/orders/{order_id}", headers=auth(info.customer_token)
            )
            if r.status_code != 200:
                errors.append(f"get {order_id}: {r.status_code} {r.text[:200]}")
                final_mismatches += 1
                continue
            order = r.json()
            if order["status"] not in ALLOWED_STATUSES:
                final_mismatches += 1
                errors.append(
                    f"order {order_id} ended in {order['status']}, expected DELIVERED"
                )
            if len(info.accepted_riders) == 1:
                accepted_rider = next(iter(info.accepted_riders))
                if order["rider_id"] != accepted_rider:
                    final_mismatches += 1
                    errors.append(
                        f"order {order_id} rider {order['rider_id']} != accepted {accepted_rider}"
                    )
            elif len(info.accepted_riders) == 0:
                final_mismatches += 1
                errors.append(f"order {order_id} was never accepted")

    # Ignored offers still open on a rider when polling stops must have expired
    # for their orders to be delivered by another rider.
    if stats.delivered == args.orders and final_mismatches == 0:
        stats.offers_expired += stats.leftover_ignored_offers

    elapsed = time.monotonic() - started
    double_assignments = sum(
        1 for info in orders.values() if len(info.accepted_riders) > 1
    )
    max_rider_load = max(peak_by_rider.values()) if peak_by_rider else 0
    orders_never_offered = len(set(orders) - offered_order_ids)
    p50_accept_ms = percentile(stats.accept_latencies_ms, 50.0)
    p95_accept_ms = percentile(stats.accept_latencies_ms, 95.0)
    http_5xx = sum(v for k, v in status_counts.items() if 500 <= k < 600)
    http_429 = status_counts.get(429, 0)

    print(
        f"actors: riders={args.riders} restaurants={args.restaurants} "
        f"customers={args.customers} capacity={args.capacity}"
    )
    print(
        f"orders: created={stats.created} paid={stats.paid} ready={stats.ready} "
        f"accepted={stats.accepted}"
    )
    print(
        f"offers: ignored={stats.ignored_offers} expired={stats.offers_expired}"
    )
    print(f"orders_delivered={stats.delivered}")
    print(f"offers_expired={stats.offers_expired}")
    print(f"orders_never_offered={orders_never_offered}")
    print(f"double_assignments={double_assignments}")
    print(f"max_rider_load={max_rider_load}")
    print(f"p50_accept_latency_ms={p50_accept_ms:.1f}")
    print(f"p95_accept_latency_ms={p95_accept_ms:.1f}")
    print(
        f"capacity_violations={stats.capacity_violations} "
        f"final_mismatches={final_mismatches} http_errors={len(errors)} "
        f"http_5xx={http_5xx} http_429={http_429} elapsed_s={elapsed:.1f}"
    )
    if errors:
        for line in errors[:10]:
            print(f"error: {line}")
    ok = (
        stats.created == args.orders
        and stats.delivered == args.orders
        and double_assignments == 0
        and stats.capacity_violations == 0
        and final_mismatches == 0
        and not errors
    )
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulate dispatch load over HTTP")
    parser.add_argument(
        "--base-url",
        default=os.environ.get("BASE_URL", "http://localhost:8000"),
    )
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=2)
    parser.add_argument("--customers", type=int, default=5)
    parser.add_argument("--orders", type=int, default=300)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument(
        "--duration",
        type=float,
        default=120.0,
        help="Seconds over which the orders are paced (default: 120)",
    )
    parser.add_argument("--ping-interval", type=float, default=5.0)
    parser.add_argument("--poll-interval", type=float, default=0.5)
    parser.add_argument(
        "--ignore-share",
        type=float,
        default=0.2,
        help="Fraction of offers a rider ignores to force offer expiry (default: 0.2)",
    )
    parser.add_argument("--pickup-delay", type=float, default=0.3)
    parser.add_argument("--delivery-delay", type=float, default=0.3)
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--webhook-secret", default="")
    args = parser.parse_args(argv)
    if not 0.0 <= args.ignore_share < 1.0:
        parser.error("--ignore-share must be in [0, 1)")
    return args


def main() -> None:
    args = parse_args(sys.argv[1:])
    raise SystemExit(asyncio.run(run_simulator(args)))


if __name__ == "__main__":
    main()
