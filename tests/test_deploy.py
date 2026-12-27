from app.db import asyncpg_connection_config


def test_postgresql_url_is_converted_for_asyncpg():
    url, connect_args = asyncpg_connection_config(
        "postgresql://user:p%40ss@db.render.com:5432/tomato"
        "?sslmode=require&channel_binding=require"
    )
    assert url.drivername == "postgresql+asyncpg"
    assert url.username == "user"
    assert url.password == "p@ss"
    assert url.host == "db.render.com"
    assert url.port == 5432
    assert url.database == "tomato"
    assert dict(url.query) == {}
    assert connect_args == {"ssl": "require"}


def test_asyncpg_url_accepts_sslmode_disable_and_drops_channel_binding():
    url, connect_args = asyncpg_connection_config(
        "postgresql://user:pass@localhost:5432/tomato"
        "?sslmode=disable&channel_binding=disable"
    )
    assert url.render_as_string(hide_password=False) == (
        "postgresql+asyncpg://user:pass@localhost:5432/tomato"
    )
    assert connect_args == {"ssl": "disable"}
