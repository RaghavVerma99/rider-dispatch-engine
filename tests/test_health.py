import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app import db as app_db
from app import main as app_main


@pytest.mark.asyncio
async def test_healthz(client):
    r = await client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "redis": "ok"}


@pytest.mark.asyncio
async def test_healthz_does_not_query_postgres(monkeypatch):
    async def fake_redis_check():
        return None

    class ExplodingEngine:
        def connect(self, *args, **kwargs):
            raise AssertionError("healthz must not query Postgres")

    monkeypatch.setattr(app_main, "check_redis", fake_redis_check)
    monkeypatch.setattr(app_db, "engine", ExplodingEngine())
    if hasattr(app_main, "check_db"):
        monkeypatch.setattr(app_main, "check_db", fake_redis_check)
    assert await app_main.healthz() == {"status": "ok", "redis": "ok"}


@pytest.mark.asyncio
async def test_healthz_fails_closed_when_redis_is_unavailable(monkeypatch):
    async def failing_redis_check():
        raise RedisConnectionError("redis unavailable")

    monkeypatch.setattr(app_main, "check_redis", failing_redis_check)
    response = await app_main.healthz()
    assert response.status_code == 503
    assert response.body == b'{"status":"unhealthy"}'


@pytest.mark.asyncio
async def test_root_redirects_to_docs(client):
    r = await client.get("/", follow_redirects=False)
    assert r.status_code in (301, 302, 303, 307, 308)
    assert r.headers["location"] == "/docs"
    docs = await client.get("/docs")
    assert docs.status_code == 200
