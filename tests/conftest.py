import asyncio
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import asyncpg
import httpx
import pytest
import pytest_asyncio
from redis.asyncio import Redis

ROOT = Path(__file__).resolve().parents[1]
DB_URL = "postgresql+asyncpg://postgres@127.0.0.1:5432/tomato_test"
ASYNC_DB_URL = "postgresql://postgres@127.0.0.1:5432/tomato_test"
REDIS_URL = "redis://127.0.0.1:6379/1"

JWT_SECRET = "test-jwt-secret-0123456789abcdef"
WEBHOOK_SECRET = "test-webhook-secret"
ADMIN_EMAIL = "admin@test.local"
ADMIN_PASSWORD = "admin-password"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def base_url():
    port = _free_port()
    env = os.environ.copy()
    env.update(
        {
            "DATABASE_URL": DB_URL,
            "REDIS_URL": REDIS_URL,
            "JWT_SECRET": JWT_SECRET,
            "PAYMENT_WEBHOOK_SECRET": WEBHOOK_SECRET,
            "ENABLE_EVAL": "true",
            "ADMIN_EMAIL": ADMIN_EMAIL,
            "ADMIN_PASSWORD": ADMIN_PASSWORD,
            "OFFER_TTL_S": "30",
            "DISPATCH_RADIUS_KM": "5",
            "RATE_LIMIT_PER_MIN": "10000",
            "PYTHONUNBUFFERED": "1",
        }
    )
    log_path = ROOT / "test-server.log"
    log_file = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        cwd=ROOT,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 20
    last_error = None
    while time.time() < deadline:
        if proc.poll() is not None:
            log_file.close()
            out = log_path.read_text(encoding="utf-8", errors="replace")
            raise RuntimeError(f"server exited early: {out}")
        try:
            r = httpx.get(f"{url}/healthz", timeout=1.0)
            if r.status_code == 200:
                break
        except Exception as exc:
            last_error = exc
        time.sleep(0.2)
    else:
        proc.terminate()
        raise RuntimeError(f"server did not start: {last_error}")
    yield url
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
    log_file.close()


@pytest_asyncio.fixture(autouse=True)
async def clean_state(base_url):
    # Clear queued work first so the background worker stops touching test rows.
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    await redis.flushdb()
    await redis.aclose()

    conn = await asyncpg.connect(ASYNC_DB_URL)
    try:
        tables = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname='public'"
        )
        names = {r["tablename"] for r in tables}
        core = {
            "offers",
            "order_events",
            "orders",
            "idempotency_keys",
            "webhook_events",
            "riders",
        }
        for attempt in range(30):
            try:
                if core <= names:
                    await conn.execute(
                        "TRUNCATE TABLE offers, order_events, orders, idempotency_keys, "
                        "webhook_events, riders RESTART IDENTITY"
                    )
                else:
                    for table in core:
                        if table in names:
                            await conn.execute(f"DELETE FROM {table}")
                if "actors" in names:
                    await conn.execute("DELETE FROM actors WHERE role <> 'admin'")
                break
            except (
                asyncpg.exceptions.DeadlockDetectedError,
                asyncpg.exceptions.ForeignKeyViolationError,
            ):
                if attempt == 29:
                    raise
                await asyncio.sleep(0.1)
    finally:
        await conn.close()
    yield


@pytest_asyncio.fixture
async def client(base_url):
    async with httpx.AsyncClient(base_url=base_url, timeout=15.0) as c:
        yield c


@pytest_asyncio.fixture
async def db():
    conn = await asyncpg.connect(ASYNC_DB_URL)
    yield conn
    await conn.close()


@pytest_asyncio.fixture
async def redis():
    r = Redis.from_url(REDIS_URL, decode_responses=True)
    yield r
    await r.aclose()
