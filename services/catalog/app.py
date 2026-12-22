import json
import os
import threading
import time
import logging
import redis
from kafka import KafkaConsumer
from fastapi import FastAPI, Response
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"catalog","msg":"%(message)s"}')
log = logging.getLogger("catalog")

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")

rds = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=1.5)
CACHE_HITS = Counter("catalog_cache_hits_total", "Catalog cache hits")
CACHE_FALLBACKS = Counter("catalog_cache_fallbacks_total", "Catalog graceful fallbacks")
EVENTS_APPLIED = Counter("catalog_events_applied_total", "Kafka events applied to read model", ["event_type"])


def apply_event(event: dict, dedup: bool = True):
    event_id = event.get("event_id")
    seen_key = f"seen:catalog:{event_id}" if event_id else None
    if dedup and seen_key and rds.exists(seen_key):
        return False
    payload = event.get("payload", {})
    store_id = payload.get("store_id")
    product_id = payload.get("product_id")
    avail = payload.get("available_after")
    if store_id and product_id and avail is not None:
        rds.hset(f"store:{store_id}:stock", product_id, int(avail))
        if dedup and seen_key:
            rds.set(seen_key, "1", ex=86400)
        EVENTS_APPLIED.labels(event.get("event_type", "unknown")).inc()
        return True
    return False


def consume_inventory_events():
    while True:
        try:
            consumer = KafkaConsumer(
                "inventory-events",
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="catalog-read-model",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            log.info("Catalog Kafka consumer connected to inventory-events")
            for msg in consumer:
                apply_event(msg.value, dedup=True)
                consumer.commit()
        except Exception as e:
            log.warning(f"Catalog consumer retry: {e}")
            time.sleep(2)


threading.Thread(target=consume_inventory_events, daemon=True).start()

app = FastAPI(title="Blinkut Catalog & Read Service (CQRS)")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/api/stores/{store_id}/products")
def list_store_products(store_id: str):
    try:
        CACHE_HITS.inc()
        stock_map = rds.hgetall(f"store:{store_id}:stock")
        products = [
            {"store_id": store_id, "product_id": pid, "available": int(qty)}
            for pid, qty in stock_map.items()
        ]
        return {"store_id": store_id, "products": products, "source": "kafka-cqrs-redis", "degraded": False}
    except Exception as e:
        CACHE_FALLBACKS.inc()
        log.warning(f"Redis unavailable, serving degraded response: {e}")
        return {"store_id": store_id, "products": [], "source": "degraded-fallback", "degraded": True}


@app.post("/internal/catalog/replay")
def replay_from_kafka():
    consumer = KafkaConsumer(
        "inventory-events",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=2000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    replayed = 0
    for msg in consumer:
        if apply_event(msg.value, dedup=False):
            replayed += 1
    consumer.close()
    return {"status": "replayed", "events_applied": replayed}
