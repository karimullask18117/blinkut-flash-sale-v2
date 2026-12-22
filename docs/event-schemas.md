# Event Schemas (Redpanda / Kafka)

All events are published via the **Transactional Outbox Pattern** (no dual writes) and partitioned by `product_id` to guarantee **per-product ordering**.

Common Envelope:
```json
{
  "event_id": "uuid-v4",
  "event_type": "string",
  "occurred_at": "2026-12-22T20:00:00Z",
  "correlation_id": "req-abc-123",
  "partition_key": "prod-1",
  "payload": {}
}
```

## 1. `inventory.reserved`
Topic: `inventory-events`
```json
{
  "reservation_id": "res-uuid",
  "store_id": "store-1",
  "product_id": "prod-1",
  "qty": 1,
  "available_after": 99,
  "expires_at": "2026-12-22T20:05:00Z"
}
```

## 1a. `inventory.seeded`
Topic: `inventory-events`
```json
{
  "store_id": "store-1",
  "product_id": "prod-1",
  "available_after": 100
}
```

## 2. `inventory.confirmed`
Topic: `inventory-events`
```json
{
  "reservation_id": "res-uuid",
  "store_id": "store-1",
  "product_id": "prod-1",
  "qty": 1,
  "order_id": "ord-uuid"
}
```

## 3. `inventory.released`
Topic: `inventory-events`
```json
{
  "reservation_id": "res-uuid",
  "store_id": "store-1",
  "product_id": "prod-1",
  "qty": 1,
  "reason": "TTL_EXPIRED | PAYMENT_FAILED",
  "available_after": 100
}
```

## 4. `order.created`
Topic: `order-events`
```json
{
  "order_id": "ord-uuid",
  "reservation_id": "res-uuid",
  "status": "PENDING_PAYMENT",
  "correlation_id": "req-abc-123"
}
```

## 5. `order.confirmed`
Topic: `order-events`
```json
{
  "order_id": "ord-uuid",
  "reservation_id": "res-uuid",
  "status": "CONFIRMED",
  "payment_ref": "pay-123"
}
```

## 6. `order.failed`
Topic: `order-events`
```json
{
  "order_id": "ord-uuid",
  "reservation_id": "res-uuid",
  "status": "FAILED",
  "reason": "PAYMENT_DECLINED"
}
```

## 7. `dlq.events`
Topic: `dlq-events`
Contains any event that exceeded max consumer retries, along with `error`, `failed_at`, and `original_topic`.
