import uuid
from dataclasses import dataclass

from fastapi import Request

from app.auth.service import decode_token
from app.errors import AppError


@dataclass(frozen=True)
class Actor:
    id: uuid.UUID
    role: str


def _actor_from_token(token: str) -> Actor:
    payload = decode_token(token)
    return Actor(id=uuid.UUID(str(payload["sub"])), role=str(payload["role"]))


async def get_current_actor(request: Request) -> Actor:
    header = request.headers.get("authorization")
    if not header:
        raise AppError(401, "UNAUTHENTICATED", "Missing authorization header")
    parts = header.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise AppError(401, "UNAUTHENTICATED", "Invalid authorization header")
    return _actor_from_token(parts[1])


def require_roles(*roles: str):
    async def dependency(request: Request) -> Actor:
        actor = await get_current_actor(request)
        if actor.role not in roles:
            raise AppError(403, "FORBIDDEN", "Insufficient role")
        return actor

    return dependency


async def get_actor_header_or_query(request: Request, token: str | None = None) -> Actor:
    header = request.headers.get("authorization")
    raw_token: str | None = None
    if header:
        parts = header.split()
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise AppError(401, "UNAUTHENTICATED", "Invalid authorization header")
        raw_token = parts[1]
    elif token:
        raw_token = token
    if not raw_token:
        raise AppError(401, "UNAUTHENTICATED", "Missing token")
    return _actor_from_token(raw_token)
