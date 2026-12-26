#!/usr/bin/env python3
"""HTTP-only load simulator for Tomato Dispatch.

Creates actors, places and pays orders, runs restaurants, riders ping and accept
offers, picks up and delivers orders. Then it verifies over the public API that
no order got two riders and no rider exceeded its capacity.
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass, field

import httpx

NEAR = {"lat": 28.47, "lng": 77.50}


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def sign_webhook(raw: bytes, secret: str, timestamp: int) -> str:
    digest = hmac.new(
        secret.encode(), f"{timestamp}.".encode() + raw, hashlib.sha256
    ).hexdigest()
    return f"t={timestamp},v1={digest}"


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
    restaurant_token: str
    total: int
    accepted_riders: set[str] = field(default_factory=set)
    final_rider_id: str | None = None


@dataclass
class Stats:
    created: int = 0
    paid: int = 0
    ready: int = 0
    accepted: int = 0
    delivered: int = 0
    double_assignments: int = 0
    capacity_violations: int = 0
    errors: list[str] = field(default_factory=list)


async def run_simulator(args: argparse.Namespace) -> int:
    secret = (
        args.webhook_secret
        or os.environ.get("PAYMENT_WEBHOOK_SECRET")
        or "dev-webhook-secret"
    )
    stats = Stats()
    errors = stats.errors
    limits = httpx.Limits(max_connections=300, max_keepalive_connections=150)
    timeout = httpx.Timeout(15.0, connect=5.0)
    started = time.monotonic()

    async with httpx.AsyncClient(
        base_url=args.base_url.rstrip("/"), timeout=timeout, limits=limits
    ) as client:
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
        accepted_offers: set[str] = set()
        seen_offers: set[str] = set()
        created_order_ids: list[str] = []
        active_deliveries: set[asyncio.Task] = set()
        stop = asyncio.Event()

        async def deliver_order(rider: dict, order_id: str, offer_id: str):
            try:
                await asyncio.sleep(random.uniform(0.3, 1.5))
                r = await client.post(
                    f"/api/orders/{order_id}/status",
                    json={"status": "PICKED_UP"},
                    headers=auth(rider["token"]),
                )
                if r.status_code != 200:
                    errors.append(
                        f"pickup {order_id} failed: {r.status_code} {r.text[:200]}"
                    )
                    return
                await asyncio.sleep(random.uniform(0.2, 0.8))
                r = await client.post(
                    f"/api/orders/{order_id}/status",
                    json={"status": "DELIVERED"},
                    headers=auth(rider["token"]),
                )
                if r.status_code != 200:
                    errors.append(
                        f"deliver {order_id} failed: {r.status_code} {r.text[:200]}"
                    )
                    return
                active_by_rider[rider["id"]] = max(
                    0, active_by_rider[rider["id"]] - 1
                )
                stats.delivered += 1
            except Exception as exc:  # noqa: BLE001
                errors.append(f"delivery task {order_id}: {exc!r}")

        async def rider_loop(rider: dict):
            last_ping = 0.0
            while not stop.is_set():
                try:
                    now = time.monotonic()
                    if now - last_ping >= args.ping_interval:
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
                        last_ping = now

                    r = await client.get(
                        f"/api/riders/{rider['id']}/offers",
                        headers=auth(rider["token"]),
                    )
                    if r.status_code != 200:
                        errors.append(
                            f"offers {rider['id']}: {r.status_code} {r.text[:200]}"
                        )
                    else:
                        for offer in r.json().get("offers", []):
                            offer_id = offer["offer_id"]
                            order_id = offer["order_id"]
                            if offer_id in seen_offers:
                                continue
                            a = await client.post(
                                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                                headers=auth(rider["token"]),
                            )
                            if a.status_code == 409:
                                seen_offers.add(offer_id)
                                continue
                            if a.status_code != 200:
                                errors.append(
                                    f"accept {offer_id}: {a.status_code} {a.text[:200]}"
                                )
                                seen_offers.add(offer_id)
                                continue
                            seen_offers.add(offer_id)
                            if offer_id in accepted_offers:
                                continue
                            accepted_offers.add(offer_id)
                            if a.json().get("status") != "accepted":
                                errors.append(f"accept {offer_id}: unexpected body {a.text}")
                                continue
                            stats.accepted += 1
                            active_by_rider[rider["id"]] += 1
                            peak = active_by_rider[rider["id"]]
                            peak_by_rider[rider["id"]] = max(
                                peak_by_rider[rider["id"]], peak
                            )
                            if peak > capacity_by_rider[rider["id"]]:
                                stats.capacity_violations += 1
                                errors.append(
                                    f"capacity exceeded by rider {rider['id']}: "
                                    f"{peak} > {capacity_by_rider[rider['id']]}"
                                )
                            info = orders.get(order_id)
                            if info is None:
                                errors.append(f"accepted unknown order {order_id}")
                            else:
                                info.accepted_riders.add(rider["id"])
                                if len(info.accepted_riders) > 1:
                                    stats.double_assignments += 1
                                    errors.append(
                                        f"order {order_id} accepted by "
                                        f"{sorted(info.accepted_riders)}"
                                    )
                            task = asyncio.create_task(
                                deliver_order(rider, order_id, offer_id)
                            )
                            active_deliveries.add(task)
                            task.add_done_callback(active_deliveries.discard)
                    await asyncio.sleep(args.poll_interval)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"rider loop {rider['id']}: {exc!r}")
                    await asyncio.sleep(0.5)

        async def place_order(index: int):
            # Pace order creation to the configured rate.
            target = started + index / args.order_rate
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
                info = OrderInfo(
                    order_id=order["id"],
                    customer_token=customer["token"],
                    restaurant_token=restaurant["token"],
                    total=order["total"],
                )
                orders[order["id"]] = info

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
                    if s.status_code != 200:
                        errors.append(
                            f"{status} {order['id']}: {s.status_code} {s.text[:200]}"
                        )
                        return
                stats.ready += 1
            except Exception as exc:  # noqa: BLE001
                errors.append(f"order task {index}: {exc!r}")

        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        order_tasks = [asyncio.create_task(place_order(i)) for i in range(args.orders)]
        await asyncio.gather(*order_tasks)

        deadline = started + args.timeout
        while time.monotonic() < deadline:
            if stats.delivered >= args.orders and not active_deliveries:
                break
            await asyncio.sleep(0.1)
        stop.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        if active_deliveries:
            await asyncio.gather(*list(active_deliveries), return_exceptions=True)

        # Final API-side check: each delivered order has the rider that accepted it.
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
            if order["status"] != "DELIVERED":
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
            elif not info.accepted_riders:
                final_mismatches += 1
                errors.append(f"order {order_id} was never accepted")

    elapsed = time.monotonic() - started
    max_peak = max(peak_by_rider.values()) if peak_by_rider else 0
    print(
        f"actors: riders={args.riders} restaurants={args.restaurants} "
        f"customers={args.customers} capacity={args.capacity}"
    )
    print(
        f"orders: created={stats.created} paid={stats.paid} ready={stats.ready} "
        f"accepted={stats.accepted} delivered={stats.delivered}"
    )
    print(f"double_assignments={stats.double_assignments}")
    print(
        f"capacity_violations={stats.capacity_violations} "
        f"max_observed_load={max_peak} final_mismatches={final_mismatches}"
    )
    print(f"http_errors={len(errors)} elapsed_s={elapsed:.1f}")
    if errors:
        for line in errors[:10]:
            print(f"error: {line}")
    ok = (
        stats.created == args.orders
        and stats.delivered == args.orders
        and stats.double_assignments == 0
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
    parser.add_argument("--riders", type=int, default=15)
    parser.add_argument("--restaurants", type=int, default=2)
    parser.add_argument("--customers", type=int, default=5)
    parser.add_argument("--orders", type=int, default=60)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--order-rate", type=float, default=2.5)
    parser.add_argument("--ping-interval", type=float, default=3.0)
    parser.add_argument("--poll-interval", type=float, default=0.25)
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--webhook-secret", default="")
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args(sys.argv[1:])
    raise SystemExit(asyncio.run(run_simulator(args)))


if __name__ == "__main__":
    main()
