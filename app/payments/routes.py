from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.payments.service import parse_event, process_payment_event, verify_signature
from app.redis import redis_client

router = APIRouter(prefix="/api/payments", tags=["payments"])


@router.post("/webhook")
async def payment_webhook(request: Request, session: AsyncSession = Depends(get_session)):
    raw_body = await request.body()
    verify_signature(request.headers.get("x-signature"), raw_body)
    event = parse_event(raw_body)
    return await process_payment_event(session, redis_client, event)
