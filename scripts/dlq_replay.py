import json
import os
import sys
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")


def replay(dlq_file: str):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    with open(dlq_file) as f:
        events = [json.loads(line) for line in f if line.strip()]
    print(f"Replaying {len(events)} DLQ events to {KAFKA_BOOTSTRAP}...")
    for e in events:
        topic = e.get("original_topic", "order-events")
        event = e.get("event", e)
        key = event.get("partition_key", "replay")
        producer.send(topic, key=key, value=event).get(timeout=5)
        print(f"  -> replayed event_id={event.get('event_id')} to topic={topic}")
    producer.flush()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python dlq_replay.py <dlq_events.jsonl>")
        sys.exit(1)
    replay(sys.argv[1])
