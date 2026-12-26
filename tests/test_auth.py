import asyncio
import time
import uuid
from datetime import datetime, timedelta, timezone

import jwt
import pytest

from app.auth import service as auth_service
from tests.conftest import ADMIN_EMAIL, ADMIN_PASSWORD, JWT_SECRET
from tests.helpers import auth, register


class _FakeResult:
    def __init__(self, row):
        self._row = row
        self._mappings = self

    def mappings(self):
        return self._mappings

    def first(self):
        return self._row


class _FakeLoginSession:
    def __init__(self, row):
        self._row = row

    async def execute(self, *args, **kwargs):
        return _FakeResult(self._row)


class _FakeBegin:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _FakeRegisterSession:
    def begin(self):
        return _FakeBegin()

    async def execute(self, *args, **kwargs):
        return _FakeResult(None)


async def _ticks_during(coro, interval=0.02):
    ticks = 0
    stop = False

    async def ticker():
        nonlocal ticks
        while not stop:
            ticks += 1
            await asyncio.sleep(interval)

    task = asyncio.create_task(ticker())
    try:
        await asyncio.sleep(0)
        result = await coro
    finally:
        stop = True
        await task
    return result, ticks


@pytest.mark.asyncio
async def test_password_hashing_does_not_block_event_loop(monkeypatch):
    def slow_verify(password_hash, password):
        time.sleep(0.3)
        return True

    def slow_hash(password):
        time.sleep(0.3)
        return "$argon2id$fake"

    monkeypatch.setattr(auth_service, "verify_password", slow_verify)
    monkeypatch.setattr(auth_service, "hash_password", slow_hash)
    actor_id = uuid.uuid4()

    started = time.perf_counter()
    login, login_ticks = await _ticks_during(
        auth_service.login_actor(
            _FakeLoginSession(
                {"id": actor_id, "role": "customer", "password_hash": "$argon2id$real"}
            ),
            email="slow@test.local",
            password="password123",
        )
    )
    login_elapsed = time.perf_counter() - started
    assert login["id"] == str(actor_id)
    assert login_elapsed >= 0.25
    assert login_ticks >= 5

    started = time.perf_counter()
    registered, register_ticks = await _ticks_during(
        auth_service.register_actor(
            _FakeRegisterSession(),
            email="slow-register@test.local",
            password="password123",
            role="customer",
            lat=None,
            lng=None,
            capacity=None,
        )
    )
    register_elapsed = time.perf_counter() - started
    assert registered["id"]
    assert register_elapsed >= 0.25
    assert register_ticks >= 5


def _assert_error_shape(body, code):
    assert set(body) == {"error"}
    assert set(body["error"]) == {"code", "message", "details"}
    assert body["error"]["code"] == code
    assert isinstance(body["error"]["message"], str)
    assert body["error"]["message"]


@pytest.mark.asyncio
async def test_register_login_and_duplicate_email(client, db):
    reg = await client.post(
        "/api/auth/register",
        json={"email": "cust@test.local", "password": "password123", "role": "customer"},
    )
    assert reg.status_code == 201
    body = reg.json()
    assert set(body) == {"id", "token"}
    payload = jwt.decode(body["token"], JWT_SECRET, algorithms=["HS256"])
    assert payload["sub"] == body["id"]
    assert payload["role"] == "customer"

    dup = await client.post(
        "/api/auth/register",
        json={"email": "CUST@test.local", "password": "password123", "role": "customer"},
    )
    assert dup.status_code == 409
    assert dup.json()["error"]["code"] == "EMAIL_TAKEN"

    login = await client.post(
        "/api/auth/login", json={"email": "cust@test.local", "password": "password123"}
    )
    assert login.status_code == 200
    assert login.json()["id"] == body["id"]

    bad = await client.post(
        "/api/auth/login", json={"email": "cust@test.local", "password": "wrong-password"}
    )
    assert bad.status_code == 401
    assert bad.json()["error"]["code"] == "UNAUTHENTICATED"

    row = await db.fetchrow("SELECT role, password_hash FROM actors WHERE email='cust@test.local'")
    assert row["role"] == "customer"
    assert row["password_hash"].startswith("$argon2")


@pytest.mark.asyncio
async def test_rider_registration_creates_capacity_row(client, db):
    rider = await register(client, "rider", lat=28.47, lng=77.5, capacity=2)
    row = await db.fetchrow(
        "SELECT capacity, load FROM riders WHERE actor_id = $1", __import__("uuid").UUID(rider["id"])
    )
    assert row["capacity"] == 2
    assert row["load"] == 0


@pytest.mark.asyncio
async def test_admin_seeded_from_env(client):
    r = await client.post(
        "/api/auth/login", json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD}
    )
    assert r.status_code == 200
    payload = jwt.decode(r.json()["token"], JWT_SECRET, algorithms=["HS256"])
    assert payload["role"] == "admin"


@pytest.mark.asyncio
async def test_register_and_login_public_roles(client):
    for i, role in enumerate(("customer", "restaurant", "rider")):
        email = f"role-{role}@test.local"
        body = {
            "email": email,
            "password": "password123",
            "role": role,
            "lat": 28.47 + i * 0.001,
            "lng": 77.50,
        }
        if role == "rider":
            body["capacity"] = 3
        reg = await client.post("/api/auth/register", json=body)
        assert reg.status_code == 201, reg.text
        assert set(reg.json()) == {"id", "token"}
        payload = jwt.decode(reg.json()["token"], JWT_SECRET, algorithms=["HS256"])
        assert payload["role"] == role
        assert payload["sub"] == reg.json()["id"]

        login = await client.post(
            "/api/auth/login", json={"email": email, "password": "password123"}
        )
        assert login.status_code == 200, login.text
        assert set(login.json()) == {"id", "token"}
        assert login.json()["id"] == reg.json()["id"]
        login_payload = jwt.decode(login.json()["token"], JWT_SECRET, algorithms=["HS256"])
        assert login_payload["role"] == role


@pytest.mark.asyncio
async def test_wrong_role_returns_403(client):
    customer = await register(client, "customer")
    restaurant = await register(client, "restaurant")
    for token in (customer["token"], restaurant["token"]):
        r = await client.get("/api/admin/delays", headers=auth(token))
        assert r.status_code == 403
        _assert_error_shape(r.json(), "FORBIDDEN")
        assert r.json()["error"]["details"] == {}

    # A customer cannot call a rider-only route, even with a valid token.
    r = await client.post(
        f"/api/riders/{customer['id']}/location",
        json={"lat": 28.47, "lng": 77.5},
        headers=auth(customer["token"]),
    )
    assert r.status_code == 403
    _assert_error_shape(r.json(), "FORBIDDEN")


@pytest.mark.asyncio
async def test_bad_token_returns_401(client):
    expired = jwt.encode(
        {
            "sub": "00000000-0000-0000-0000-000000000001",
            "role": "customer",
            "iat": int((datetime.now(timezone.utc) - timedelta(hours=2)).timestamp()),
            "exp": int((datetime.now(timezone.utc) - timedelta(hours=1)).timestamp()),
        },
        JWT_SECRET,
        algorithm="HS256",
    )
    wrong_secret = jwt.encode(
        {
            "sub": "00000000-0000-0000-0000-000000000001",
            "role": "customer",
            "exp": int((datetime.now(timezone.utc) + timedelta(hours=1)).timestamp()),
        },
        "wrong-secret-that-is-at-least-32-bytes-long",
        algorithm="HS256",
    )
    cases = [
        {},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer not-a-token"},
        {"Authorization": "Token abc.def.ghi"},
        {"Authorization": f"Bearer {expired}"},
        {"Authorization": f"Bearer {wrong_secret}"},
    ]
    for headers in cases:
        r = await client.get("/api/admin/delays", headers=headers)
        assert r.status_code == 401, (headers, r.text)
        _assert_error_shape(r.json(), "UNAUTHENTICATED")


@pytest.mark.asyncio
async def test_validation_and_not_found_error_shape(client):
    # Bad body: missing required fields and invalid role.
    r = await client.post("/api/auth/register", json={"email": "not-an-email"})
    assert r.status_code == 422
    body = r.json()
    _assert_error_shape(body, "VALIDATION_ERROR")
    assert isinstance(body["error"]["details"], list)
    assert body["error"]["details"]
    for item in body["error"]["details"]:
        assert set(item) == {"loc", "msg", "type"}

    r = await client.post(
        "/api/auth/register",
        json={"email": "x@test.local", "password": "password123", "role": "admin"},
    )
    assert r.status_code == 422
    _assert_error_shape(r.json(), "VALIDATION_ERROR")

    # Malformed JSON is also a validation error in the standard shape.
    r = await client.post(
        "/api/auth/register",
        content="{not-json",
        headers={"Content-Type": "application/json"},
    )
    assert r.status_code == 422
    _assert_error_shape(r.json(), "VALIDATION_ERROR")

    # Unknown route.
    r = await client.get("/api/does-not-exist")
    assert r.status_code == 404
    body = r.json()
    _assert_error_shape(body, "NOT_FOUND")
    assert body["error"]["details"] == {}

    r = await client.get("/totally-unknown")
    assert r.status_code == 404
    _assert_error_shape(r.json(), "NOT_FOUND")

    r = await client.get("/api/eval/actors")
    assert r.status_code == 405
    _assert_error_shape(r.json(), "METHOD_NOT_ALLOWED")
