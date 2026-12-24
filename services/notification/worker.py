import json
import os
import time
import logging
import redis
from kafka import KafkaConsumer, KafkaProducer

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"notification","msg":"%(message)s"}')
log = logging.getLogger("notification")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
rds = redis.Redis.from_url(REDIS_URL, decode_responses=True)


def process_event(event: dict):
    payload = event.get("payload", {})
    # Poison-pill hook for testing DLQ end-to-end
    if payload.get("simulate_failure") or event.get("simulate_failure"):
        raise RuntimeError("Simulated notification delivery failure (poison pill)")
    log.info(f"Sent notification event_id={event.get('event_id')} type={event.get('event_type')} order_id={payload.get('order_id')}")


def run():
    while True:
        try:
            consumer = KafkaConsumer(
                "order-events",
                bootstrap_servers=KAFKA_BOOTSTRAP,
                group_id="notification-worker",
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            dlq_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            log.info("Notification worker connected to order-events (DLQ enabled)")
            for msg in consumer:
                event = msg.value
                event_id = event.get("event_id")
                seen_key = f"seen:notif:{event_id}" if event_id else None
                if seen_key and rds.exists(seen_key):
                    continue
                last_err = None
                for attempt in range(1, MAX_RETRIES + 1):
                    try:
                        process_event(event)
                        last_err = None
                        break
                    except Exception as err:
                        last_err = err
                        log.warning(f"Attempt {attempt}/{MAX_RETRIES} failed for event_id={event_id}: {err}")
                        time.sleep(0.2 * attempt)
                if last_err is not None:
                    dlq_producer.send("dlq-events", {
                        "original_topic": "order-events",
                        "event": event,
                        "error": str(last_err),
                        "failed_at": time.time(),
                    }).get(timeout=5)
                    log.error(f"Routed event_id={event_id} to dlq-events")
                elif seen_key:
                    rds.set(seen_key, "1", ex=86400)
                consumer.commit()
        except Exception as e:
            log.warning(f"Notification worker reconnecting: {e}")
            time.sleep(2)


if __name__ == "__main__":
    run()
