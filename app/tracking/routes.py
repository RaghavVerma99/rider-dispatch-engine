import uuid

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.deps import Actor, get_actor_header_or_query
from app.db import get_session
from app.redis import redis_client
from app.tracking.service import authorize_tracking, stream_response

router = APIRouter(prefix="/api/orders", tags=["tracking"])


@router.get("/{order_id}/track")
async def track_order(
    order_id: uuid.UUID,
    actor: Actor = Depends(get_actor_header_or_query),
    session: AsyncSession = Depends(get_session),
):
    await authorize_tracking(session, order_id=order_id, actor=actor)
    return stream_response(order_id, redis_client)
