import uuid

from fastapi import APIRouter, Depends

from app.auth.deps import Actor, get_actor_header_or_query
from app.db import SessionLocal
from app.redis import pubsub_redis_client
from app.tracking.service import authorize_tracking, stream_response

router = APIRouter(prefix="/api/orders", tags=["tracking"])


@router.get("/{order_id}/track")
async def track_order(
    order_id: uuid.UUID,
    actor: Actor = Depends(get_actor_header_or_query),
):
    # Close the authorization session before streaming; a yield dependency
    # would keep a pool connection checked out for the lifetime of the stream.
    async with SessionLocal() as session:
        await authorize_tracking(session, order_id=order_id, actor=actor)
    return await stream_response(order_id, pubsub_redis_client)
