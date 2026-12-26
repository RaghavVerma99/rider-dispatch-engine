from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import get_session
from app.errors import AppError
from app.eval.service import create_eval_actors

router = APIRouter(prefix="/api/eval", tags=["eval"])


class Near(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    riders: int = Field(ge=0, le=500)
    restaurants: int = Field(ge=0, le=100)
    customers: int = Field(ge=0, le=100)
    near: Near
    rider_capacity: int = Field(default=2, ge=1, le=100)


@router.post("/actors")
async def create_actors(body: EvalActorsRequest, session: AsyncSession = Depends(get_session)):
    if not settings.enable_eval:
        raise AppError(404, "NOT_FOUND", "Not found")
    return await create_eval_actors(
        session,
        riders=body.riders,
        restaurants=body.restaurants,
        customers=body.customers,
        near=body.near.model_dump(),
        rider_capacity=body.rider_capacity,
    )
