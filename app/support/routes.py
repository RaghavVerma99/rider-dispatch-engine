import uuid

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.deps import Actor, require_roles
from app.db import get_session
from app.ratelimit import enforce_rate_limit
from app.redis import redis_client
from app.support.service import admin_delays, support_ask

router = APIRouter(tags=["support"])


class SupportAskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=1000)
    order_id: uuid.UUID | None = None


@router.post("/api/support/ask")
async def ask_support(
    body: SupportAskRequest,
    actor: Actor = Depends(require_roles("customer")),
):
    await enforce_rate_limit(redis_client, route="support", actor_key=str(actor.id))
    return await support_ask(
        customer_id=actor.id,
        question=body.question,
        order_id=body.order_id,
    )


@router.get("/api/admin/delays")
async def get_admin_delays(
    actor: Actor = Depends(require_roles("admin")),
    session: AsyncSession = Depends(get_session),
):
    return await admin_delays(session)
