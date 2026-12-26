import hashlib
import hmac
import json
import time
import uuid

from tests.conftest import WEBHOOK_SECRET


async def register(client, role="customer", **extra):
    email = f"{role}-{uuid.uuid4().hex[:10]}@test.local"
    body = {"email": email, "password": "password123", "role": role, **extra}
    r = await client.post("/api/auth/register", json=body)
    assert r.status_code == 201, r.text
    data = r.json()
    data["email"] = email
    data["password"] = "password123"
    return data


def auth(token):
    return {"Authorization": f"Bearer {token}"}


async def place_order(client, token, restaurant_id, key=None, items=None, delivery=None):
    key = key or uuid.uuid4().hex
    body = {
        "restaurant_id": restaurant_id,
        "items": items or [{"name": "Biryani", "qty": 1, "price": 25000}],
        "delivery": delivery or {"lat": 28.47, "lng": 77.50},
    }
    r = await client.post(
        "/api/orders",
        json=body,
        headers={**auth(token), "Idempotency-Key": key},
    )
    return r, body, key


def webhook_headers(raw: bytes, secret: str = WEBHOOK_SECRET, t: int | None = None, sig: str | None = None):
    t = int(time.time()) if t is None else t
    if sig is None:
        digest = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
        sig = digest
    return {"X-Signature": f"t={t},v1={sig}", "Content-Type": "application/json"}


async def pay_order(client, order_id, amount, event_id=None, t=None, secret=WEBHOOK_SECRET, sig=None):
    event_id = event_id or f"evt_{uuid.uuid4().hex[:12]}"
    payload = {
        "id": event_id,
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": amount},
    }
    raw = json.dumps(payload).encode()
    r = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers=webhook_headers(raw, secret=secret, t=t, sig=sig),
    )
    return r, payload, raw


async def set_status(client, token, order_id, status):
    return await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": status},
        headers=auth(token),
    )
