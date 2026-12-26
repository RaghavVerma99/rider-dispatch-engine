import uuid
from typing import Literal

from pydantic import BaseModel, Field, StrictInt


class OrderItem(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    qty: StrictInt = Field(ge=1, le=1000)
    price: StrictInt = Field(ge=0, le=1_000_000_000)


class Delivery(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class OrderCreate(BaseModel):
    restaurant_id: uuid.UUID
    items: list[OrderItem] = Field(min_length=1, max_length=100)
    delivery: Delivery


class StatusUpdate(BaseModel):
    status: Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
