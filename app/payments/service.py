import hashlib
import hmac
import json
import time
import uuid

from pydantic import BaseModel, Field, StrictInt, ValidationError
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.errors import AppError
from app.orders.service import publish_order_status


class PaymentData(BaseModel):
    order_id: uuid.UUID
    amount: StrictInt


class PaymentEvent(BaseModel):
    id: str = Field(min_length=1, max_length=200)
    type: str = Field(min_length=1, max_length=100)
    data: PaymentData


def verify_signature(signature_header: str | None, raw_body: bytes) -> None:
    if not signature_header or not settings.payment_webhook_secret:
        raise AppError(401, "BAD_SIGNATURE", "Missing or invalid webhook signature")
    parts = {}
    for part in signature_header.split(","):
        if "=" in part:
            key, value = part.split("=", 1)
            parts[key.strip()] = value.strip()
    t = parts.get("t")
    v1 = parts.get("v1")
    if not t or not v1 or not t.isdigit():
        raise AppError(401, "BAD_SIGNATURE", "Malformed webhook signature")
    expected = hmac.new(
        settings.payment_webhook_secret.encode("utf-8"),
        f"{t}.".encode("utf-8") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected, v1.lower()):
        raise AppError(401, "BAD_SIGNATURE", "Webhook signature does not match")
    if abs(int(time.time()) - int(t)) > 300:
        raise AppError(400, "STALE_SIGNATURE", "Webhook timestamp is outside the allowed window")


def parse_event(raw_body: bytes) -> PaymentEvent:
    try:
        data = json.loads(raw_body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise AppError(422, "VALIDATION_ERROR", "Request body must be valid JSON")
    try:
        return PaymentEvent.model_validate(data)
    except ValidationError as exc:
        details = []
        for err in exc.errors():
            details.append(
                {
                    "loc": list(err.get("loc", [])),
                    "msg": str(err.get("msg", "Invalid value")),
                    "type": str(err.get("type", "value_error")),
                }
            )
        raise AppError(422, "VALIDATION_ERROR", "Validation failed", details)


async def process_payment_event(
    session: AsyncSession, redis: Redis, event: PaymentEvent
) -> dict:
    if event.type != "payment.succeeded":
        return {"status": "ignored"}

    duplicate = False
    changed = False
    publish = None
    async with session.begin():
        inserted = (
            await session.execute(
                text(
                    """
                    INSERT INTO webhook_events (id) VALUES (:id)
                    ON CONFLICT (id) DO NOTHING
                    RETURNING id
                    """
                ),
                {"id": event.id},
            )
        ).first()
        if inserted is None:
            duplicate = True
        else:
            order = (
                await session.execute(
                    text("SELECT * FROM orders WHERE id = :id FOR UPDATE"),
                    {"id": event.data.order_id},
                )
            ).mappings().first()
            if order is None:
                raise AppError(404, "NOT_FOUND", "Order not found")
            if event.data.amount != order["total"]:
                raise AppError(422, "AMOUNT_MISMATCH", "Payment amount does not match order total")
            updated = (
                await session.execute(
                    text(
                        """
                        UPDATE orders SET payment_status = 'PAID'
                        WHERE id = :id AND payment_status = 'PENDING'
                        RETURNING id, status
                        """
                    ),
                    {"id": event.data.order_id},
                )
            ).mappings().first()
            if updated is not None:
                changed = True
                await session.execute(
                    text(
                        """
                        INSERT INTO order_events (order_id, type, data)
                        VALUES (:order_id, 'payment', CAST(:data AS jsonb))
                        """
                    ),
                    {
                        "order_id": event.data.order_id,
                        "data": json.dumps({"payment_status": "PAID", "amount": event.data.amount}),
                    },
                )
                publish = {"status": updated["status"], "payment_status": "PAID"}

    if duplicate:
        return {"status": "duplicate"}
    if changed and publish is not None:
        await publish_order_status(
            redis,
            str(event.data.order_id),
            publish["status"],
            payment_status="PAID",
        )
    return {"status": "ok"}
