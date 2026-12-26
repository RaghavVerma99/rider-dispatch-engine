import asyncio
import uuid

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.service import create_token, hash_password


async def create_eval_actors(
    session: AsyncSession,
    *,
    riders: int,
    restaurants: int,
    customers: int,
    near: dict,
    rider_capacity: int,
) -> dict:
    password_hash = await asyncio.to_thread(hash_password, "eval-password-not-used")
    lat = near["lat"]
    lng = near["lng"]
    result = {"riders": [], "restaurants": [], "customers": []}

    async with session.begin():
        for _ in range(restaurants):
            actor_id = uuid.uuid4()
            email = f"restaurant-{actor_id.hex}@eval.local"
            await session.execute(
                text(
                    """
                    INSERT INTO actors (id, role, email, password_hash, lat, lng)
                    VALUES (:id, 'restaurant', :email, :hash, :lat, :lng)
                    """
                ),
                {"id": actor_id, "email": email, "hash": password_hash, "lat": lat, "lng": lng},
            )
            result["restaurants"].append({"id": str(actor_id), "token": create_token(actor_id, "restaurant")})

        for _ in range(riders):
            actor_id = uuid.uuid4()
            email = f"rider-{actor_id.hex}@eval.local"
            await session.execute(
                text(
                    """
                    INSERT INTO actors (id, role, email, password_hash, lat, lng)
                    VALUES (:id, 'rider', :email, :hash, :lat, :lng)
                    """
                ),
                {"id": actor_id, "email": email, "hash": password_hash, "lat": lat, "lng": lng},
            )
            await session.execute(
                text("INSERT INTO riders (actor_id, capacity, load) VALUES (:id, :capacity, 0)"),
                {"id": actor_id, "capacity": rider_capacity},
            )
            result["riders"].append(
                {"id": str(actor_id), "token": create_token(actor_id, "rider"), "capacity": rider_capacity}
            )

        for _ in range(customers):
            actor_id = uuid.uuid4()
            email = f"customer-{actor_id.hex}@eval.local"
            await session.execute(
                text(
                    """
                    INSERT INTO actors (id, role, email, password_hash, lat, lng)
                    VALUES (:id, 'customer', :email, :hash, :lat, :lng)
                    """
                ),
                {"id": actor_id, "email": email, "hash": password_hash, "lat": lat, "lng": lng},
            )
            result["customers"].append({"id": str(actor_id), "token": create_token(actor_id, "customer")})

    return result
