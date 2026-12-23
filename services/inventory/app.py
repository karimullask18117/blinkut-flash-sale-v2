import asyncio
import json
import os
import time
import uuid
import hmac
import hashlib
import logging
import threading
from contextlib import asynccontextmanager
from typing import List, Optional

import psycopg2
from psycopg2.pool import ThreadedConnectionPool
import redis
from fastapi import FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"inventory","msg":"%(message)s"}')
log = logging.getLogger("inventory")

DB_URL = os.getenv("DATABASE_URL", "postgresql://blinkut:blinkut_password@postgres:5432/blinkut")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
ENABLE_EVAL_HOOKS = os.getenv("ENABLE_EVAL_HOOKS", "false").lower() == "true"
SERVICE_TOKEN = os.getenv("SERVICE_TOKEN", "dev-service-token")
REQUIRE_AUTH = os.getenv("REQUIRE_AUTH", "true").lower() == "true"
TTL_SECONDS = int(os.getenv("RESERVATION_TTL_SECONDS", "300"))
MAX_CONCURRENT = int(os.getenv("MAX_CONCURRENT_RESERVES", "200"))
RATE_LIMIT_PER_SEC = int(os.getenv("RATE_LIMIT_PER_SEC", "50"))
WAITING_ROOM_MAX = int(os.getenv("WAITING_ROOM_MAX", "500"))

REQ_COUNT = Counter("inventory_requests_total", "Inventory HTTP requests", ["endpoint", "status"])
REQ_LATENCY = Histogram("inventory_request_seconds", "Inventory latency", ["endpoint"])
WAITING_ROOM_GAUGE = Gauge("inventory_waiting_room_size", "Active users in waiting room")

pool: Optional[ThreadedConnectionPool] = None
rds: Optional[redis.Redis] = None
semaphore = threading.BoundedSemaphore(MAX_CONCURRENT)


def verify_bearer(authorization: Optional[str]) -> Optional[str]:
    if not REQUIRE_AUTH:
        return "anonymous"
    if not authorization or not authorization.startswith("Bearer "):
        return None
    token = authorization.split(" ", 1)[1].strip()
    if token == SERVICE_TOKEN:
        return "internal-service"
    return token if len(token) == 64 else None


def verify_internal_bearer(authorization: Optional[str]) -> bool:
    if not authorization or not authorization.startswith("Bearer "):
        return False
    return authorization.split(" ", 1)[1].strip() == SERVICE_TOKEN


def check_rate_limit(key: str) -> bool:
    try:
        bucket = int(time.time())
        rkey = f"rl:{key}:{bucket}"
        count = rds.incr(rkey)
        if count == 1:
            rds.expire(rkey, 2)
        return count <= RATE_LIMIT_PER_SEC
    except Exception:
        return True


def init_db():
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS inventory (
                    store_id TEXT NOT NULL,
                    product_id TEXT NOT NULL,
                    available INT NOT NULL CHECK (available >= 0),
                    reserved INT NOT NULL DEFAULT 0 CHECK (reserved >= 0),
                    version INT NOT NULL DEFAULT 1,
                    PRIMARY KEY (store_id, product_id)
                );
                CREATE TABLE IF NOT EXISTS reservations (
                    reservation_id TEXT PRIMARY KEY,
                    store_id TEXT NOT NULL,
                    product_id TEXT NOT NULL,
                    qty INT NOT NULL,
                    status TEXT NOT NULL,
                    expires_at TIMESTAMPTZ NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT NOW()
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
            conn.commit()
    finally:
        conn.rollback()
        pool.putconn(conn)


async def release_expired_loop():
    while True:
        await asyncio.sleep(5)
        try:
            conn = pool.getconn()
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE reservations
                        SET status = 'RELEASED'
                        WHERE status = 'HELD' AND expires_at < NOW()
                        RETURNING reservation_id, store_id, product_id, qty
                    """)
                    expired = cur.fetchall()
                    for res_id, store_id, product_id, qty in expired:
                        cur.execute("""
                            UPDATE inventory
                            SET available = available + %s, reserved = reserved - %s, version = version + 1
                            WHERE store_id = %s AND product_id = %s
                            RETURNING available
                        """, (qty, qty, store_id, product_id))
                        avail = cur.fetchone()[0]
                        cur.execute("""
                            INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                            VALUES (%s, 'inventory-events', %s, 'inventory.released', %s)
                        """, (str(uuid.uuid4()), product_id, json.dumps({
                            "reservation_id": res_id,
                            "store_id": store_id,
                            "product_id": product_id,
                            "qty": qty,
                            "reason": "TTL_EXPIRED",
                            "available_after": avail,
                        })))
                    conn.commit()
            finally:
                conn.rollback()
                pool.putconn(conn)
        except Exception as e:
            log.error(f"reaper_error={e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, rds
    pool = ThreadedConnectionPool(1, 30, DB_URL)
    rds = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    init_db()
    task = asyncio.create_task(release_expired_loop())
    yield
    task.cancel()
    pool.closeall()


app = FastAPI(title="Blinkut Inventory Service", lifespan=lifespan)


class EvalSetupReq(BaseModel):
    store_id: str
    product_id: str
    stock: int
    users: List[str]


class ReserveReq(BaseModel):
    store_id: str
    product_id: str
    qty: int = 1


class InternalResReq(BaseModel):
    reservation_id: str
    order_id: Optional[str] = None
    reason: Optional[str] = "PAYMENT_FAILED"


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/api/eval/setup")
def eval_setup(req: EvalSetupReq):
    if not ENABLE_EVAL_HOOKS:
        raise HTTPException(status_code=403, detail="Eval hooks disabled")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO inventory (store_id, product_id, available, reserved, version)
                VALUES (%s, %s, %s, 0, 1)
                ON CONFLICT (store_id, product_id)
                DO UPDATE SET available = EXCLUDED.available, reserved = 0, version = inventory.version + 1
            """, (req.store_id, req.product_id, req.stock))
            cur.execute("""
                INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                VALUES (%s, 'inventory-events', %s, 'inventory.seeded', %s)
            """, (str(uuid.uuid4()), req.product_id, json.dumps({
                "store_id": req.store_id,
                "product_id": req.product_id,
                "available_after": req.stock,
            })))
            conn.commit()
    finally:
        conn.rollback()
        pool.putconn(conn)
    users = []
    for u in req.users:
        tok = hmac.new(SERVICE_TOKEN.encode(), u.encode(), hashlib.sha256).hexdigest()
        users.append({"id": u, "token": tok})
    return {"users": users}


@app.post("/api/cart/reserve")
def reserve(
    req: ReserveReq,
    request: Request,
    authorization: Optional[str] = Header(default=None),
):
    start = time.time()
    corr_id = request.headers.get("X-Correlation-ID", str(uuid.uuid4()))
    caller = verify_bearer(authorization)
    if caller is None:
        REQ_COUNT.labels("/api/cart/reserve", "401").inc()
        raise HTTPException(status_code=401, detail="Invalid or missing bearer token")

    if not semaphore.acquire(blocking=False):
        REQ_COUNT.labels("/api/cart/reserve", "429").inc()
        return Response(
            content=json.dumps({"detail": "Load shedding active, retry shortly"}),
            status_code=429,
            headers={"Retry-After": "1", "Content-Type": "application/json"},
        )

    # Per-caller rate limit
    if not check_rate_limit(caller):
        semaphore.release()
        REQ_COUNT.labels("/api/cart/reserve", "429").inc()
        return Response(
            content=json.dumps({"detail": "Rate limit exceeded"}),
            status_code=429,
            headers={"Retry-After": "1", "Content-Type": "application/json"},
        )

    # Waiting room / load shedding
    wr_key = f"wr:{req.store_id}:{req.product_id}"
    try:
        wr_size = rds.scard(wr_key)
        WAITING_ROOM_GAUGE.set(wr_size)
        if wr_size >= WAITING_ROOM_MAX and not rds.sismember(wr_key, caller):
            semaphore.release()
            REQ_COUNT.labels("/api/cart/reserve", "429").inc()
            return Response(
                content=json.dumps({"detail": "Waiting room full, retry shortly"}),
                status_code=429,
                headers={"Retry-After": "2", "Content-Type": "application/json"},
            )
        rds.sadd(wr_key, caller)
        rds.expire(wr_key, 30)
    except Exception:
        pass

    try:
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                # Atomic conditional update guarantees zero oversell
                cur.execute("""
                    UPDATE inventory
                    SET available = available - %s, reserved = reserved + %s, version = version + 1
                    WHERE store_id = %s AND product_id = %s AND available >= %s
                    RETURNING available
                """, (req.qty, req.qty, req.store_id, req.product_id, req.qty))
                row = cur.fetchone()
                if not row:
                    conn.rollback()
                    REQ_COUNT.labels("/api/cart/reserve", "409").inc()
                    raise HTTPException(status_code=409, detail="Sold out")
                available_after = row[0]
                res_id = f"res-{uuid.uuid4()}"
                cur.execute("""
                    INSERT INTO reservations (reservation_id, store_id, product_id, qty, status, expires_at)
                    VALUES (%s, %s, %s, %s, 'HELD', NOW() + (%s || ' seconds')::INTERVAL)
                """, (res_id, req.store_id, req.product_id, req.qty, str(TTL_SECONDS)))
                cur.execute("""
                    INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                    VALUES (%s, 'inventory-events', %s, 'inventory.reserved', %s)
                """, (str(uuid.uuid4()), req.product_id, json.dumps({
                    "reservation_id": res_id,
                    "store_id": req.store_id,
                    "product_id": req.product_id,
                    "qty": req.qty,
                    "available_after": available_after,
                    "correlation_id": corr_id,
                })))
                conn.commit()
                REQ_COUNT.labels("/api/cart/reserve", "200").inc()
                REQ_LATENCY.labels("/api/cart/reserve").observe(time.time() - start)
                return {"reservation_id": res_id}
        finally:
            conn.rollback()
            pool.putconn(conn)
    finally:
        semaphore.release()


@app.post("/internal/reservations/confirm")
def confirm_reservation(
    req: InternalResReq,
    authorization: Optional[str] = Header(default=None),
):
    if not verify_internal_bearer(authorization):
        raise HTTPException(status_code=401, detail="Invalid service bearer token")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT store_id, product_id, qty, status FROM reservations WHERE reservation_id = %s FOR UPDATE", (req.reservation_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Reservation not found")
            store_id, product_id, qty, status = row
            if status == "CONFIRMED":
                return {"status": "CONFIRMED", "idempotent": True}
            if status != "HELD":
                raise HTTPException(status_code=409, detail=f"Cannot confirm reservation in state {status}")
            cur.execute("UPDATE reservations SET status = 'CONFIRMED' WHERE reservation_id = %s", (req.reservation_id,))
            cur.execute("UPDATE inventory SET reserved = reserved - %s, version = version + 1 WHERE store_id = %s AND product_id = %s", (qty, store_id, product_id))
            cur.execute("""
                INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                VALUES (%s, 'inventory-events', %s, 'inventory.confirmed', %s)
            """, (str(uuid.uuid4()), product_id, json.dumps({
                "reservation_id": req.reservation_id,
                "store_id": store_id,
                "product_id": product_id,
                "qty": qty,
                "order_id": req.order_id,
            })))
            conn.commit()
            return {"status": "CONFIRMED"}
    finally:
        conn.rollback()
        pool.putconn(conn)


@app.post("/internal/reservations/release")
def release_reservation(
    req: InternalResReq,
    authorization: Optional[str] = Header(default=None),
):
    if not verify_internal_bearer(authorization):
        raise HTTPException(status_code=401, detail="Invalid service bearer token")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT store_id, product_id, qty, status FROM reservations WHERE reservation_id = %s FOR UPDATE", (req.reservation_id,))
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Reservation not found")
            store_id, product_id, qty, status = row
            if status == "RELEASED":
                return {"status": "RELEASED", "idempotent": True}
            if status != "HELD":
                raise HTTPException(status_code=409, detail=f"Cannot release reservation in state {status}")
            cur.execute("UPDATE reservations SET status = 'RELEASED' WHERE reservation_id = %s", (req.reservation_id,))
            cur.execute("UPDATE inventory SET available = available + %s, reserved = reserved - %s, version = version + 1 WHERE store_id = %s AND product_id = %s RETURNING available", (qty, qty, store_id, product_id))
            avail = cur.fetchone()[0]
            cur.execute("""
                INSERT INTO outbox_events (event_id, topic, partition_key, event_type, payload)
                VALUES (%s, 'inventory-events', %s, 'inventory.released', %s)
            """, (str(uuid.uuid4()), product_id, json.dumps({
                "reservation_id": req.reservation_id,
                "store_id": store_id,
                "product_id": product_id,
                "qty": qty,
                "reason": req.reason,
                "available_after": avail,
            })))
            conn.commit()
            return {"status": "RELEASED"}
    finally:
        conn.rollback()
        pool.putconn(conn)


@app.get("/internal/inventory/{store_id}/{product_id}")
def get_inventory(
    store_id: str,
    product_id: str,
    authorization: Optional[str] = Header(default=None),
):
    if not verify_internal_bearer(authorization):
        raise HTTPException(status_code=401, detail="Invalid service bearer token")
    conn = pool.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT available, reserved FROM inventory WHERE store_id = %s AND product_id = %s",
                (store_id, product_id),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Inventory not found")
            return {"store_id": store_id, "product_id": product_id, "available": row[0], "reserved": row[1]}
    finally:
        conn.rollback()
        pool.putconn(conn)
