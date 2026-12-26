import asyncio
import os
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import httpx
import pytest
import pytest_asyncio
from redis.asyncio import Redis

ROOT = Path(__file__).resolve().parents[1]
ASYNC_DB_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5432/tomato_test"
)
if ASYNC_DB_URL.startswith("postgresql+asyncpg://"):
    ASYNC_DB_URL = "postgresql://" + ASYNC_DB_URL[len("postgresql+asyncpg://") :]
DB_URL = "postgresql+asyncpg://" + ASYNC_DB_URL[len("postgresql://") :]
REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/1")


def _ensure_test_database() -> None:
    parts = urlsplit(ASYNC_DB_URL)
    dbname = parts.path.lstrip("/")
    admin_url = urlunsplit((parts.scheme, parts.netloc, "/postgres", "", ""))

    async def run():
        conn = await asyncpg.connect(admin_url)
        try:
            exists = await conn.fetchval(
                "SELECT 1 FROM pg_database WHERE datname = $1", dbname
            )
            if not exists:
                await conn.execute(f'CREATE DATABASE "{dbname}"')
        finally:
            await conn.close()

    asyncio.run(run())

JWT_SECRET = "test-jwt-secret-0123456789abcdef"
WEBHOOK_SECRET = "test-webhook-secret"
ADMIN_EMAIL = "admin@test.local"
ADMIN_PASSWORD = "admin-password"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def _run_server(env_overrides: dict[str, str], log_name: str):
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
            "RATE_LIMIT_PER_MIN": "30",
            "PYTHONUNBUFFERED": "1",
        }
    )
    env.update(env_overrides)
    log_path = ROOT / log_name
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
    try:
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
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        if not log_file.closed:
            log_file.close()


@pytest.fixture(scope="session")
def base_url():
    _ensure_test_database()
    with _run_server({}, "test-server.log") as url:
        yield url


@pytest.fixture(scope="session")
def eval_disabled_url(base_url):
    with _run_server({"ENABLE_EVAL": "false"}, "test-server-eval-disabled.log") as url:
        yield url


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
