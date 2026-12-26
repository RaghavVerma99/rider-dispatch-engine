import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.errors import AppError

_hasher = PasswordHasher()


def hash_password(password: str) -> str:
    return _hasher.hash(password)


def verify_password(password_hash: str | None, password: str) -> bool:
    if not password_hash:
        return False
    try:
        return _hasher.verify(password_hash, password)
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False


def create_token(actor_id: str | uuid.UUID, role: str) -> str:
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(actor_id),
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(seconds=settings.jwt_ttl_seconds)).timestamp()),
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm="HS256")


def decode_token(token: str) -> dict:
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=["HS256"])
    except jwt.ExpiredSignatureError:
        raise AppError(401, "UNAUTHENTICATED", "Token expired")
    except jwt.PyJWTError:
        raise AppError(401, "UNAUTHENTICATED", "Invalid token")
    if not payload.get("sub") or not payload.get("role"):
        raise AppError(401, "UNAUTHENTICATED", "Invalid token")
    try:
        uuid.UUID(str(payload["sub"]))
    except ValueError:
        raise AppError(401, "UNAUTHENTICATED", "Invalid token")
    if payload["role"] not in ("customer", "restaurant", "rider", "admin"):
        raise AppError(401, "UNAUTHENTICATED", "Invalid token")
    return payload


async def register_actor(
    session: AsyncSession,
    *,
    email: str,
    password: str,
    role: str,
    lat: float | None,
    lng: float | None,
    capacity: int | None,
) -> dict:
    email = email.strip().lower()
    actor_id = uuid.uuid4()
    # Argon2 is CPU-heavy; keep it off the event loop.
    password_hash = await asyncio.to_thread(hash_password, password)
    rider_capacity = capacity if capacity is not None else 1
    try:
        async with session.begin():
            await session.execute(
                text(
                    """
                    INSERT INTO actors (id, role, email, password_hash, lat, lng)
                    VALUES (:id, :role, :email, :hash, :lat, :lng)
                    """
                ),
                {
                    "id": actor_id,
                    "role": role,
                    "email": email,
                    "hash": password_hash,
                    "lat": lat,
                    "lng": lng,
                },
            )
            if role == "rider":
                await session.execute(
                    text("INSERT INTO riders (actor_id, capacity, load) VALUES (:id, :capacity, 0)"),
                    {"id": actor_id, "capacity": rider_capacity},
                )
    except IntegrityError:
        raise AppError(409, "EMAIL_TAKEN", "Email is already registered")
    return {"id": str(actor_id), "token": create_token(actor_id, role)}


async def login_actor(session: AsyncSession, *, email: str, password: str) -> dict:
    email = email.strip().lower()
    row = (
        await session.execute(
            text("SELECT id, role, password_hash FROM actors WHERE email = :email"),
            {"email": email},
        )
    ).mappings().first()
    if row is None or not await asyncio.to_thread(
        verify_password, row["password_hash"], password
    ):
        raise AppError(401, "UNAUTHENTICATED", "Invalid email or password")
    return {"id": str(row["id"]), "token": create_token(row["id"], row["role"])}


async def seed_admin(session: AsyncSession) -> None:
    if not settings.admin_email or not settings.admin_password:
        return
    email = settings.admin_email.strip().lower()
    password_hash = await asyncio.to_thread(hash_password, settings.admin_password)
    async with session.begin():
        await session.execute(
            text(
                """
                INSERT INTO actors (id, role, email, password_hash)
                VALUES (:id, 'admin', :email, :hash)
                ON CONFLICT (email) DO NOTHING
                """
            ),
            {"id": uuid.uuid4(), "email": email, "hash": password_hash},
        )
