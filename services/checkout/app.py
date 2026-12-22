import hashlib
import hmac
import json
import os
import uuid
import logging
import asyncio
import time
from contextlib import asynccontextmanager
from typing import Optional

import httpx
import psycopg2
from psycopg2.pool import ThreadedConnectionPool
from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"checkout","msg":"%(message)s"}')
log = logging.getLogger("checkout")

DB_URL = os.getenv("DATABASE_URL", "postgresql://blinkut:blinkut_password@localhost:5432/blinkut")
INVENTORY_URL = os.getenv("INVENTORY_URL", "http://localhost:8002")
MOCK_PAYMENT_URL = os.getenv("MOCK_PAYMENT_URL", "http://mock-payment-service:8005")
AUTO_TRIGGER_MOCK_PAYMENT = os.getenv("AUTO_TRIGGER_MOCK_PAYMENT", "false").lower() == "true"
WEBHOOK_SECRET = os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
SERVICE_TOKEN = os.getenv("SERVICE_TOKEN", "dev-service-token")
REQUIRE_AUTH = os.getenv("REQUIRE_AUTH", "true").lower() == "true"
PAYMENT_TIMEOUT_SECONDS = int(os.getenv("PAYMENT_TIMEOUT_SECONDS", "30"))
WEBHOOK_MAX_AGE_SECONDS = int(os.getenv("WEBHOOK_MAX_AGE_SECONDS", "300"))

ORDER_EVENTS = Counter("checkout_orders_total", "Checkout orders", ["status"])
pool: Optional[ThreadedConnectionPool] = None


def verify_bearer(authorization: Optional[str]) -> bool:
    if not REQUIRE_AUTH:
        return True
    if not authorization or not authorization.startswith("Bearer "):
        return False
    token = authorization.split(" ", 1)[1].strip()
    return token == SERVICE_TOKEN or len(token) == 64


def init_db():
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY,
                    reservation_id TEXT NOT NULL,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    status TEXT NOT NULL,
                    payment_ref TEXT,
                    payment_deadline_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE TABLE IF NOT EXISTS outbox_events (
                    event_id TEXT PRIMARY KEY,
                    topic TEXT NOT NULL,
                    partition_key TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    published BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                );
            """)
            cur.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS payment_deadline_at TIMESTAMPTZ")
            conn.commit()
    finally:
        conn.rollback()
        pool.putconn(conn)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = ThreadedConnectionPool(1, 20, DB_URL)
    init_db()
    timeout_task = asyncio.create_task(payment_timeout_loop())
    yield
    timeout_task.cancel()
    pool.closeall()


app = FastAPI(title="Blinkut Checkout Service", lifespan=lifespan)


class CheckoutReq(BaseModel):
    reservation_id: str


def verify_signature(raw_body: bytes, sig_header: str) -> bool:
    if not sig_header:
        return False
    parts = {}
    for item in sig_header.split(","):
        item = item.strip()
        if "=" in item:
            k, v = item.split("=", 1)
            parts[k.strip()] = v.strip()
        elif "-" in item:
            k, v = item.split("-", 1)
            parts[k.strip()] = v.strip()
    t = parts.get("t")
    v1 = parts.get("v1")
    if not t or not v1:
        return False
    try:
        timestamp = int(t)
    except ValueError:
        return False
    if abs(int(time.time()) - timestamp) > WEBHOOK_MAX_AGE_SECONDS:
        return False
    signed_payload = f"{t}.".encode() + raw_body
    expected = hmac.new(WEBHOOK_SECRET.encode(), signed_payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, v1)


async def release_reservation(reservation_id: str, reason: str) -> bool:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(
            f"{INVENTORY_URL}/internal/reservations/release",
            json={"reservation_id": reservation_id, "reason": reason},
            headers={"Authorization": f"Bearer {SERVICE_TOKEN}"},
        )
        return resp.status_code == 200


async def payment_timeout_loop():
    while True:
        await asyncio.sleep(5)
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT id, reservation_id
                    FROM orders
                    WHERE status = 'PENDING_PAYMENT'
                      AND payment_deadline_at IS NOT NULL
                      AND payment_deadline_at < NOW()
                    ORDER BY payment_deadline_at
                    LIMIT 50
                    FOR UPDATE SKIP LOCKED
                """)
                timed_out = cur.fetchall()
                if not timed_out:
                    conn.rollback()
                    continue
            for order_id, reservation_id in timed_out:
                try:
                    released = await release_reservation(reservation_id, "PAYMENT_TIMEOUT")
                    if not released:
                        conn.rollback()
                        log.warning(f"payment_timeout_release_failed order_id={order_id} reservation_id={reservation_id}")
                        continue
                    with conn.cursor() as cur:
                        cur.execute("""
                            UPDATE orders
                            SET status = 'FAILED', updated_at = NOW()
                            WHERE id = %s AND status = 'PENDING_PAYMENT'
                        """, (order_id,))
                        cur.execute("""
                            INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                            VALUES (%s, 'order-events', %s, 'order.failed', %s)
                        """, (str(uuid.uuid4()), order_id, json.dumps({
                            "order_id": order_id,
                            "reservation_id": reservation_id,
                            "status": "FAILED",
                            "reason": "PAYMENT_TIMEOUT",
                        })))
                        conn.commit()
                except Exception as e:
                    conn.rollback()
                    log.warning(f"payment_timeout_error order_id={order_id} err={e}")
        except Exception as e:
            conn.rollback()
            log.warning(f"payment_timeout_scan_error err={e}")
        finally:
            conn.rollback()
            pool.putconn(conn)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/api/checkout")
async def checkout(
    req: CheckoutReq,
    request: Request,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    authorization: Optional[str] = Header(default=None),
):
    corr_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    if not verify_bearer(authorization):
        raise HTTPException(status_code=401, detail="Invalid or missing bearer token")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id, status, reservation_id FROM orders WHERE idempotency_key = %s", (idempotency_key,))
            existing = cur.fetchone()
            if existing:
                if existing[2] != req.reservation_id:
                    raise HTTPException(status_code=409, detail="Idempotency-Key reused with a different reservation")
                return {"id": existing[0], "status": existing[1]}
            order_id = f"ord-{uuid.uuid4()}"
            cur.execute("""
                INSERT INTO orders (
                    id, reservation_id, idempotency_key, status, payment_deadline_at
                )
                VALUES (%s, %s, %s, 'PENDING_PAYMENT', NOW() + (%s || ' seconds')::INTERVAL)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
            """, (order_id, req.reservation_id, idempotency_key, str(PAYMENT_TIMEOUT_SECONDS)))
            created = cur.fetchone()
            if not created:
                conn.rollback()
                cur.execute(
                    "SELECT id, status, reservation_id FROM orders WHERE idempotency_key = %s",
                    (idempotency_key,),
                )
                existing = cur.fetchone()
                if existing and existing[2] == req.reservation_id:
                    return {"id": existing[0], "status": existing[1]}
                raise HTTPException(status_code=409, detail="Idempotency-Key reused with a different reservation")
            order_id, status = created
            cur.execute("""
                INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                VALUES (%s, 'order-events', %s, 'order.created', %s)
            """, (str(uuid.uuid4()), order_id, json.dumps({
                "order_id": order_id,
                "reservation_id": req.reservation_id,
                "status": "PENDING_PAYMENT",
                "correlation_id": corr_id,
            })))
            conn.commit()
            ORDER_EVENTS.labels("PENDING_PAYMENT").inc()
    finally:
        conn.rollback()
        pool.putconn(conn)

    if AUTO_TRIGGER_MOCK_PAYMENT:
        try:
            async with httpx.AsyncClient(timeout=2.0) as client:
                await client.post(
                    f"{MOCK_PAYMENT_URL}/api/mock-payments/charge",
                    json={"order_id": order_id},
                )
        except Exception as e:
            log.warning(f"mock_payment_trigger_failed order_id={order_id} corr_id={corr_id} err={e}")

    return {"id": order_id, "status": status}


@app.post("/api/payments/webhook")
async def payment_webhook(request: Request, x_signature: str = Header(..., alias="x-signature")):
    raw_body = await request.body()
    if not verify_signature(raw_body, x_signature):
        raise HTTPException(status_code=401, detail="Invalid signature")
    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise HTTPException(status_code=400, detail="Invalid JSON webhook body")
    order_id = payload.get("order_id")
    status = payload.get("status", "SUCCEEDED").upper()
    payment_ref = payload.get("payment_ref", f"pay-{uuid.uuid4()}")

    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT reservation_id, status FROM orders WHERE id = %s FOR UPDATE", (order_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Order not found")
            reservation_id, cur_status = row
            if cur_status in ("CONFIRMED", "FAILED"):
                return {"id": order_id, "status": cur_status, "idempotent": True}

            async with httpx.AsyncClient(timeout=5.0) as client:
                if status == "SUCCEEDED":
                    resp = await client.post(
                        f"{INVENTORY_URL}/internal/reservations/confirm",
                        json={"reservation_id": reservation_id, "order_id": order_id},
                        headers={"Authorization": f"Bearer {SERVICE_TOKEN}"},
                    )
                    if resp.status_code != 200:
                        raise HTTPException(status_code=502, detail="Failed to confirm reservation")
                    new_status = "CONFIRMED"
                else:
                    resp = await client.post(
                        f"{INVENTORY_URL}/internal/reservations/release",
                        json={"reservation_id": reservation_id, "reason": "PAYMENT_FAILED"},
                        headers={"Authorization": f"Bearer {SERVICE_TOKEN}"},
                    )
                    if resp.status_code != 200:
                        raise HTTPException(status_code=502, detail="Failed to release reservation")
                    new_status = "FAILED"

            cur.execute("UPDATE orders SET status = %s, payment_ref = %s, updated_at = NOW() WHERE id = %s", (new_status, payment_ref, order_id))
            cur.execute("""
                INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                VALUES (%s, 'order-events', %s, %s, %s)
            """, (str(uuid.uuid4()), order_id, f"order.{new_status.lower()}", json.dumps({
                "order_id": order_id,
                "reservation_id": reservation_id,
                "status": new_status,
                "payment_ref": payment_ref,
            })))
            conn.commit()
            ORDER_EVENTS.labels(new_status).inc()
            return {"id": order_id, "status": new_status}
    finally:
        conn.rollback()
        pool.putconn(conn)


@app.get("/api/orders/{order_id}")
def get_order(order_id: str, authorization: Optional[str] = Header(default=None)):
    if not verify_bearer(authorization):
        raise HTTPException(status_code=401, detail="Invalid or missing bearer token")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT id, reservation_id, status, payment_ref FROM orders WHERE id = %s", (order_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Order not found")
            return {"id": row[0], "reservation_id": row[1], "status": row[2], "payment_ref": row[3]}
    finally:
        conn.rollback()
        pool.putconn(conn)
