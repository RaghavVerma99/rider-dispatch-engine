import uuid

from fastapi import APIRouter, Depends, Header
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.deps import Actor, get_current_actor, require_roles
from app.db import get_session
from app.errors import AppError
from app.orders.schemas import OrderCreate, StatusUpdate
from app.orders.service import create_order, get_order_for_actor, update_order_status
from app.redis import redis_client

router = APIRouter(prefix="/api/orders", tags=["orders"])


@router.post("", status_code=201)
async def place_order(
    body: OrderCreate,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: Actor = Depends(require_roles("customer")),
    session: AsyncSession = Depends(get_session),
):
    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            422,
            "VALIDATION_ERROR",
            "Idempotency-Key header is required",
            [{"loc": ["header", "Idempotency-Key"], "msg": "Field required", "type": "missing"}],
        )
    if len(idempotency_key) > 255:
        raise AppError(
            422,
            "VALIDATION_ERROR",
            "Idempotency-Key is too long",
            [{"loc": ["header", "Idempotency-Key"], "msg": "Maximum length is 255", "type": "value_error"}],
        )
    return await create_order(
        session,
        customer_id=actor.id,
        idempotency_key=idempotency_key,
        body=body.model_dump(mode="json"),
    )


@router.get("/{order_id}")
async def get_order(
    order_id: uuid.UUID,
    actor: Actor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_session),
):
    return await get_order_for_actor(session, order_id=order_id, actor=actor)


@router.post("/{order_id}/status")
async def change_status(
    order_id: uuid.UUID,
    body: StatusUpdate,
    actor: Actor = Depends(get_current_actor),
    session: AsyncSession = Depends(get_session),
):
    return await update_order_status(
        session,
        redis_client,
        order_id=order_id,
        actor=actor,
        target_status=body.status,
    )
