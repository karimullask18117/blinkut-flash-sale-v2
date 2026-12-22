import json
import os
import time
import logging
import psycopg2
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"outbox-relay","msg":"%(message)s"}')
log = logging.getLogger("outbox-relay")

DB_URL = os.getenv("DATABASE_URL", "postgresql://blinkut:blinkut_password@postgres:5432/blinkut")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "redpanda:9092")

def connect_producer():
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",
                retries=5,
            )
        except Exception as e:
            log.warning(f"Waiting for Kafka/Redpanda: {e}")
            time.sleep(2)

def run():
    producer = connect_producer()
    conn = psycopg2.connect(DB_URL)
    conn.autocommit = False
    log.info("Outbox relay started")

    while True:
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT event_id, topic, partition_key, event_type, payload, created_at
                    FROM outbox_events
                    WHERE published = FALSE
                    ORDER BY created_at ASC
                    LIMIT 100
                    FOR UPDATE SKIP LOCKED
                """)
                rows = cur.fetchall()
                if not rows:
                    conn.rollback()
                    time.sleep(0.2)
                    continue

                for event_id, topic, partition_key, event_type, payload, created_at in rows:
                    envelope = {
                        "event_id": event_id,
                        "event_type": event_type,
                        "occurred_at": created_at.isoformat() if created_at else None,
                        "correlation_id": payload.get("correlation_id"),
                        "partition_key": partition_key,
                        "payload": payload,
                    }
                    producer.send(topic, key=partition_key, value=envelope).get(timeout=5)
                    cur.execute("UPDATE outbox_events SET published = TRUE WHERE event_id = %s", (event_id,))
                    log.info(f"Published event_id={event_id} topic={topic} type={event_type}")

                conn.commit()
        except Exception as e:
            conn.rollback()
            log.error(f"Relay error: {e}")
            time.sleep(1)

if __name__ == "__main__":
    run()
