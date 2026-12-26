import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.config import settings
from app.db import check_db, engine, init_schema
from app.redis import check_redis, close_redis

logger = logging.getLogger("tomato")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_schema()
    yield
    await close_redis()
    await engine.dispose()


app = FastAPI(title="Tomato Dispatch", version="0.1.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz():
    try:
        await check_db()
        await check_redis()
    except Exception:
        logger.exception("health check failed")
        return JSONResponse(status_code=503, content={"status": "unhealthy"})
    return {"status": "ok", "db": "ok", "redis": "ok"}
