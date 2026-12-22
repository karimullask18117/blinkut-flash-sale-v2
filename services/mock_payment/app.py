import asyncio
import hashlib
import hmac
import json
import os
import random
import time
import uuid
import httpx
from fastapi import FastAPI
from pydantic import BaseModel

WEBHOOK_URL = os.getenv("CHECKOUT_WEBHOOK_URL", "http://checkout-service:8003/api/payments/webhook")
WEBHOOK_SECRET = os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
DEFAULT_FAIL_RATE = float(os.getenv("FAIL_RATE", "0.15"))

app = FastAPI(title="Blinkut Mock Payment Provider")


class ChargeReq(BaseModel):
    order_id: str
    delay_seconds: float = 0.5
    fail_rate: float = DEFAULT_FAIL_RATE
    force_status: str | None = None


def sign_payload(raw_body: bytes) -> str:
    ts = str(int(time.time()))
    signed = f"{ts}.".encode() + raw_body
    sig = hmac.new(WEBHOOK_SECRET.encode(), signed, hashlib.sha256).hexdigest()
    return f"t={ts}, v1={sig}"


async def send_webhook(order_id: str, delay_seconds: float, status: str):
    await asyncio.sleep(delay_seconds)
    body = json.dumps({
        "order_id": order_id,
        "status": status,
        "payment_ref": f"pay-{uuid.uuid4()}",
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "x-signature": sign_payload(body),
    }
    async with httpx.AsyncClient(timeout=5.0) as client:
        for attempt in range(3):
            try:
                resp = await client.post(WEBHOOK_URL, content=body, headers=headers)
                if resp.status_code < 500:
                    return
            except Exception:
                await asyncio.sleep(0.5 * (attempt + 1))


@app.post("/api/mock-payments/charge")
async def charge(req: ChargeReq):
    status = req.force_status
    if not status:
        status = "FAILED" if random.random() < req.fail_rate else "SUCCEEDED"
    asyncio.create_task(send_webhook(req.order_id, req.delay_seconds, status))
    return {"accepted": True, "order_id": req.order_id, "scheduled_status": status, "delay_seconds": req.delay_seconds}
