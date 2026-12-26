import uuid

from fastapi import APIRouter, Depends, Response
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.deps import Actor, require_roles
from app.db import get_session
from app.errors import AppError
from app.redis import redis_client
from app.riders.service import accept_offer, list_pending_offers, record_location

router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationUpdate(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


@router.post("/{rider_id}/location", status_code=204)
async def post_location(
    rider_id: uuid.UUID,
    body: LocationUpdate,
    actor: Actor = Depends(require_roles("rider")),
    session: AsyncSession = Depends(get_session),
):
    if actor.id != rider_id:
        raise AppError(403, "FORBIDDEN", "You can only update your own location")
    await record_location(
        session, redis_client, rider_id=rider_id, lat=body.lat, lng=body.lng
    )
    return Response(status_code=204)


@router.get("/{rider_id}/offers")
async def get_offers(
    rider_id: uuid.UUID,
    actor: Actor = Depends(require_roles("rider")),
    session: AsyncSession = Depends(get_session),
):
    return await list_pending_offers(session, rider_id=rider_id, actor_id=actor.id)


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    actor: Actor = Depends(require_roles("rider")),
    session: AsyncSession = Depends(get_session),
):
    if actor.id != rider_id:
        raise AppError(403, "FORBIDDEN", "You can only accept your own offers")
    return await accept_offer(session, redis_client, rider_id=rider_id, offer_id=offer_id)
