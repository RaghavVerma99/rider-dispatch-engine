import jwt
import pytest

from tests.conftest import ADMIN_EMAIL, ADMIN_PASSWORD, JWT_SECRET
from tests.helpers import auth, register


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
async def test_validation_and_not_found_error_shape(client):
    r = await client.post("/api/auth/register", json={"email": "not-an-email"})
    assert r.status_code == 422
    body = r.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == "VALIDATION_ERROR"
    assert set(body["error"]) == {"code", "message", "details"}
    assert isinstance(body["error"]["details"], list)

    r = await client.get("/api/does-not-exist")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "NOT_FOUND"

    r = await client.get("/api/eval/actors")
    assert r.status_code == 405
    assert r.json()["error"]["code"] == "METHOD_NOT_ALLOWED"
