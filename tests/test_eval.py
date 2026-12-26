import jwt
import pytest

from tests.conftest import JWT_SECRET


@pytest.mark.asyncio
async def test_eval_actors_exact_shapes(client):
    body = {
        "riders": 3,
        "restaurants": 1,
        "customers": 1,
        "near": {"lat": 28.47, "lng": 77.5},
        "rider_capacity": 2,
    }
    r = await client.post("/api/eval/actors", json=body)
    assert r.status_code == 200
    data = r.json()
    assert set(data) == {"riders", "restaurants", "customers"}
    assert len(data["riders"]) == 3
    assert len(data["restaurants"]) == 1
    assert len(data["customers"]) == 1
    for rider in data["riders"]:
        assert set(rider) == {"id", "token", "capacity"}
        assert rider["capacity"] == 2
        payload = jwt.decode(rider["token"], JWT_SECRET, algorithms=["HS256"])
        assert payload["role"] == "rider"
    for key in ("restaurants", "customers"):
        for actor in data[key]:
            assert set(actor) == {"id", "token"}


@pytest.mark.asyncio
async def test_eval_restaurants_placed_at_near(client, db):
    r = await client.post(
        "/api/eval/actors",
        json={
            "riders": 0,
            "restaurants": 1,
            "customers": 0,
            "near": {"lat": 28.47, "lng": 77.5},
            "rider_capacity": 2,
        },
    )
    restaurant_id = r.json()["restaurants"][0]["id"]
    row = await db.fetchrow(
        "SELECT lat, lng FROM actors WHERE id = $1", __import__("uuid").UUID(restaurant_id)
    )
    assert row["lat"] == pytest.approx(28.47)
    assert row["lng"] == pytest.approx(77.5)
