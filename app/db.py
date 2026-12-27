from collections.abc import AsyncIterator
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings


def asyncpg_connection_config(database_url: str) -> tuple[URL, dict[str, object]]:
    """Convert a postgresql:// URL into SQLAlchemy asyncpg URL and connect args.

    Render and other providers hand out ``postgresql://`` URLs and may include
    libpq SSL options. SQLAlchemy needs the asyncpg driver name, asyncpg takes
    ``ssl`` (not ``sslmode``) as a connect argument, and asyncpg does not
    implement channel binding, so that libpq-only parameter is dropped.
    """
    url = make_url(database_url)
    if url.drivername in ("postgresql", "postgres"):
        url = url.set(drivername="postgresql+asyncpg")
    elif url.drivername != "postgresql+asyncpg":
        raise ValueError("DATABASE_URL must use the postgresql:// scheme")

    query = dict(url.query)
    connect_args: dict[str, object] = {}
    sslmode = query.pop("sslmode", None)
    if sslmode is not None:
        connect_args["ssl"] = sslmode
    query.pop("channel_binding", None)
    if query != dict(url.query):
        url = url.set(query=query)
    return url, connect_args


DATABASE_URL, DATABASE_CONNECT_ARGS = asyncpg_connection_config(settings.database_url)

engine = create_async_engine(
    DATABASE_URL,
    connect_args=DATABASE_CONNECT_ARGS,
    pool_pre_ping=True,
    pool_size=settings.db_pool_size,
    max_overflow=settings.db_max_overflow,
)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionLocal() as session:
        yield session


async def init_schema() -> None:
    schema_path = Path(__file__).with_name("schema.sql")
    if not schema_path.exists():
        return
    sql = schema_path.read_text(encoding="utf-8")
    statements = [part.strip() for part in sql.split(";") if part.strip()]
    async with engine.begin() as conn:
        for statement in statements:
            await conn.exec_driver_sql(statement)


async def check_db() -> None:
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
