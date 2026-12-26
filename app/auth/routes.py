import re
from typing import Literal

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.service import login_actor, register_actor
from app.db import get_session
from app.ratelimit import enforce_rate_limit
from app.redis import redis_client

router = APIRouter(prefix="/api/auth", tags=["auth"])

EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class RegisterRequest(BaseModel):
    email: str = Field(min_length=3, max_length=254)
    password: str = Field(min_length=6, max_length=128)
    role: Literal["customer", "restaurant", "rider"]
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    capacity: int | None = Field(default=None, ge=1, le=100)

    @field_validator("email")
    @classmethod
    def validate_email(cls, value: str) -> str:
        value = value.strip()
        if not EMAIL_RE.match(value):
            raise ValueError("Invalid email address")
        return value


class LoginRequest(BaseModel):
    email: str = Field(min_length=3, max_length=254)
    password: str = Field(min_length=1, max_length=128)


@router.post("/register", status_code=201)
async def register(body: RegisterRequest, session: AsyncSession = Depends(get_session)):
    return await register_actor(
        session,
        email=body.email,
        password=body.password,
        role=body.role,
        lat=body.lat,
        lng=body.lng,
        capacity=body.capacity,
    )


@router.post("/login")
async def login(
    body: LoginRequest, request: Request, session: AsyncSession = Depends(get_session)
):
    host = request.client.host if request.client else "unknown"
    await enforce_rate_limit(
        redis_client,
        route="login",
        actor_key=f"{host}:{body.email.strip().lower()}",
    )
    return await login_actor(session, email=body.email, password=body.password)
