import re
import uuid

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import SessionLocal
from app.errors import AppError
from app.support.delays import classify_delay

ALL_STATUSES = ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED")
STATUS_RE = re.compile(r"\b(" + "|".join(ALL_STATUSES) + r")\b")


def answer_is_grounded(answer: str, status: str) -> bool:
    mentioned = set(STATUS_RE.findall(answer.upper()))
    return status in mentioned and mentioned <= {status}


async def _fetch_order_for_support(session: AsyncSession, customer_id, order_id):
    base_select = """
        SELECT o.*, a.lat AS restaurant_lat, a.lng AS restaurant_lng,
               (SELECT count(*) FROM offers f
                WHERE f.order_id = o.id AND f.status = 'expired') AS expired_offers,
               now() AS db_now
        FROM orders o
        JOIN actors a ON a.id = o.restaurant_id
    """
    if order_id is not None:
        row = (
            await session.execute(
                text(base_select + " WHERE o.id = :order_id AND o.customer_id = :customer_id"),
                {"order_id": order_id, "customer_id": customer_id},
            )
        ).mappings().first()
    else:
        row = (
            await session.execute(
                text(
                    base_select
                    + """
                    WHERE o.customer_id = :customer_id
                      AND o.status NOT IN ('DELIVERED', 'CANCELLED')
                    ORDER BY o.created_at DESC
                    LIMIT 1
                    """
                ),
                {"customer_id": customer_id},
            )
        ).mappings().first()
    return dict(row) if row is not None else None


async def _ask_llm(question: str, facts: dict) -> str | None:
    if not settings.llm_base_url or not settings.llm_model:
        return None
    url = settings.llm_base_url.rstrip("/") + "/chat/completions"
    headers = {"Content-Type": "application/json"}
    if settings.llm_api_key:
        headers["Authorization"] = f"Bearer {settings.llm_api_key}"
    body = {
        "model": settings.llm_model,
        "temperature": 0,
        "messages": [
            {
                "role": "system",
                "content": (
                    "You are a food delivery support assistant. Use only the supplied facts. "
                    "State the order status exactly as given. Never invent a status or write data."
                ),
            },
            {"role": "user", "content": f"Question: {question}\nFacts: {facts}"},
        ],
    }
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.post(url, json=body, headers=headers)
            response.raise_for_status()
            data = response.json()
            answer = data["choices"][0]["message"]["content"].strip()
            return answer or None
    except Exception:
        return None


async def support_ask(*, customer_id: uuid.UUID, question: str, order_id) -> dict:
    async with SessionLocal() as session:
        order = await _fetch_order_for_support(session, customer_id, order_id)
    if order is None:
        raise AppError(404, "NOT_FOUND", "Order not found")

    reason, minutes = classify_delay(order, order["db_now"], order["expired_offers"])
    facts = {
        "order_id": str(order["id"]),
        "status": order["status"],
        "payment_status": order["payment_status"],
        "total": int(order["total"]),
        "rider_assigned": order["rider_id"] is not None,
        "delay_reason": reason,
        "minutes": minutes,
    }
    template = (
        f"Your order {order['id']} is currently {order['status']}. "
        f"Payment is {order['payment_status']}. Delay reason: {reason}."
    )
    answer = template
    llm_answer = await _ask_llm(question, facts)
    if llm_answer and answer_is_grounded(llm_answer, order["status"]):
        answer = llm_answer
    return {"answer": answer, "facts": facts, "delay_reason": reason}


async def admin_delays(session: AsyncSession) -> dict:
    rows = (
        await session.execute(
            text(
                """
                SELECT o.*,
                       (SELECT count(*) FROM offers f
                        WHERE f.order_id = o.id AND f.status = 'expired') AS expired_offers,
                       now() AS db_now
                FROM orders o
                WHERE o.status NOT IN ('DELIVERED', 'CANCELLED')
                ORDER BY o.created_at
                """
            )
        )
    ).mappings().all()
    delays = []
    for row in rows:
        reason, minutes = classify_delay(dict(row), row["db_now"], row["expired_offers"])
        delays.append(
            {
                "order_id": str(row["id"]),
                "status": row["status"],
                "reason": reason,
                "minutes": minutes,
            }
        )
    return {"delays": delays}
