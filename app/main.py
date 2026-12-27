import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.auth.routes import router as auth_router
from app.auth.service import seed_admin
from app.config import is_production_runtime, settings, validate_runtime_secrets
from app.db import SessionLocal, engine, init_schema
from app.dispatch.service import run_sweeper, run_worker
from app.errors import (
    AppError,
    app_error_handler,
    error_response,
    http_exception_handler,
    validation_error_handler,
)
from app.eval.routes import router as eval_router
from app.logging_filters import install_log_redaction
from app.orders.routes import router as orders_router
from app.payments.routes import router as payments_router
from app.redis import check_redis, close_redis, redis_client
from app.riders.routes import router as riders_router
from app.support.routes import router as support_router
from app.tracking.routes import router as tracking_router

install_log_redaction()
logger = logging.getLogger("tomato")


@asynccontextmanager
async def lifespan(app: FastAPI):
    validate_runtime_secrets(settings, production=is_production_runtime())
    await init_schema()
    async with SessionLocal() as session:
        await seed_admin(session)
    worker_task = asyncio.create_task(run_worker(redis_client), name="dispatch-worker")
    sweeper_task = asyncio.create_task(run_sweeper(redis_client), name="dispatch-sweeper")
    try:
        yield
    finally:
        for task in (worker_task, sweeper_task):
            task.cancel()
        await asyncio.gather(worker_task, sweeper_task, return_exceptions=True)
        await close_redis()
        await engine.dispose()


app = FastAPI(title="Tomato Dispatch", version="0.1.0", lifespan=lifespan)
app.add_exception_handler(AppError, app_error_handler)
app.add_exception_handler(RequestValidationError, validation_error_handler)
app.add_exception_handler(StarletteHTTPException, http_exception_handler)


@app.exception_handler(Exception)
async def unhandled_exception_handler(request, exc):
    logger.exception("unhandled error")
    return error_response(500, "INTERNAL_ERROR", "Internal server error")


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse(url="/docs")


@app.get("/healthz")
async def healthz():
    try:
        await check_redis()
    except Exception:
        logger.exception("health check failed")
        return JSONResponse(status_code=503, content={"status": "unhealthy"})
    return {"status": "ok", "redis": "ok"}


app.include_router(auth_router)
app.include_router(eval_router)
app.include_router(orders_router)
app.include_router(payments_router)
app.include_router(riders_router)
app.include_router(tracking_router)
app.include_router(support_router)
