# Blinkut Flash Sale — Zero-Oversell Festival Spike Platform

Production-ready event-driven microservices architecture for Blinkut's 500 dark stores, built to survive a 50,000-unit flash drop across 20 hot products with **zero oversell**, **idempotent sagas**, **CQRS read scaling**, **spike protection**, **chaos recovery**, **DLQ replay**, and **Prometheus + Grafana + AI Ops observability**.

## Architecture

```
Client / k6
   │
   ▼
[Catalog & Read Service :8001] ◄── Redis Cache ◄── [Redpanda (Kafka)] ◄── [Outbox Relay]
   │                                                      ▲                     │
   ▼                                                      │                     ▼
[Inventory Service :8002] ── Postgres (atomic row lock + outbox)       [Notification Worker]
   ▲                                                                            │
   │                                                                            ▼
[Checkout Service :8003] ── Postgres (saga + idempotency + outbox)     [DLQ + Replay Tool]
   │
   ├──► [Mock Payment Provider :8005] (delayed, HMAC-SHA256 signed, configurable fail rate)
   └──► [Prometheus :9090] ──► [Grafana :3000] & [AI Ops Copilot :8004]
```

## Quick Start

```bash
docker compose up --build
```

## Public Deployment

The public frontend and API gateway are available at:

https://laughing-barnacle-v676p6457w9x3w55g-18000.app.github.dev

Public Vercel frontend (7-day public link):

https://blinkut-flash-sale-public.vercel.app

The public deployment runs the complete Docker Compose stack in a GitHub Codespace.

Services:
- **Professional Frontend**: `http://localhost:18000`
- **Catalog & Read Service**: `http://localhost:18001`
- **Inventory Service**: `http://localhost:18002`
- **Checkout Service**: `http://localhost:18003`
- **AI Ops Copilot**: `http://localhost:18004`
- **Mock Payment Provider**: `http://localhost:18005`
- **Prometheus**: `http://localhost:19090`
- **Grafana**: `http://localhost:13000` (import `monitoring/grafana-dashboard.json`)
- **Loki**: `http://localhost:13100`

## Required Test Hooks & Key Environment Variables

Enabled via `ENABLE_EVAL_HOOKS=true` (`PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`):
- `REQUIRE_AUTH=true` — enforces `Authorization: Bearer <token>` on `/api/cart/reserve` and `/api/checkout`
- `MAX_CONCURRENT_RESERVES=200` — semaphore backpressure returning `429` + `Retry-After`
- `RATE_LIMIT_PER_SEC=50` — per-caller Redis sliding window rate limit
- `WAITING_ROOM_MAX=500` — Redis-backed waiting room cap per `(store_id, product_id)`
- `RESERVATION_TTL_SECONDS=300` — reservation hold TTL before automatic release
- `AUTO_TRIGGER_MOCK_PAYMENT=false` — set `true` to have `POST /api/checkout` auto-fire delayed signed webhooks via `mock-payment-service`

### Endpoints

1. **Seed Stock & Users**
   ```bash
   curl -X POST http://localhost:18002/api/eval/setup \
     -H "Content-Type: application/json" \
     -d '{"store_id": "store-1", "product_id": "prod-1", "stock": 100, "users": ["u1", "u2"]}'
   ```
2. **Reserve Inventory** (`409` sold out, `429` + `Retry-After` load shed)
   ```bash
   curl -X POST http://localhost:18002/api/cart/reserve \
     -H "Authorization: Bearer <token>" \
     -H "Content-Type: application/json" \
     -d '{"store_id": "store-1", "product_id": "prod-1", "qty": 1}'
   ```
3. **Checkout Saga** (Idempotent via `Idempotency-Key`)
   ```bash
   curl -X POST http://localhost:18003/api/checkout \
     -H "Authorization: Bearer <token>" \
     -H "Idempotency-Key: idem-001" \
     -H "Content-Type: application/json" \
     -d '{"reservation_id": "<res_id>"}'
   ```
4. **Payment Webhook** (`x-signature: t=<unix>, v1=<hex HMAC-SHA256>`)
   Secret: `whsec_aiopen_r2_test`
5. **Order Status**
   ```bash
   curl http://localhost:18003/api/orders/<order_id>
   ```
6. **Catalog Read Model (CQRS + Graceful Degradation)**
   ```bash
   curl http://localhost:18001/api/stores/store-1/products
   ```
7. **Event Replay from Kafka/Redpanda (Rebuild Redis Read Model)**
   ```bash
   curl -X POST http://localhost:18001/internal/catalog/replay
   ```
8. **AI Ops Copilot (Prometheus + Correlated Logs)**
   ```bash
   curl -X POST http://localhost:18004/api/aiops/ask \
     -H "Content-Type: application/json" \
     -d '{"question": "why did checkout errors spike at 20:03?"}'
   ```

## Load Testing (k6)

```bash
docker run --rm -e BASE_URL=http://host.docker.internal:18002 \
  -e SERVICE_TOKEN=dev-service-token \
  -v "$PWD:/scripts" -w /scripts grafana/k6:latest run k6/flash_sale.js
```

The run writes `load-test-summary.json` containing:
- RPS
- p95 latency
- Unexpected-error rate
- Oversell count

The script seeds 100 units and 500 test users, drives 1,000 requests/sec,
and fails if the inventory reserved count exceeds the seeded stock.

Latest deployed run:
- RPS: 908.10
- p95 latency: 946.11 ms
- Error rate: 0%
- Oversell count: 0

Latest verification:
- Integration tests: 2 passed
- Consumer recovery chaos test: passed
- DLQ poison-pill routing and replay: passed
- Public storefront/API URL: `https://laughing-barnacle-v676p6457w9x3w55g-18000.app.github.dev`

## Automated Tests

```bash
pytest tests/
```

## Chaos Test & DLQ Replay

- Kill consumer mid-flow & verify recovery: `./scripts/chaos_kill_consumer.sh`
- Replay Dead-Letter Queue: `python scripts/dlq_replay.py <dlq_events.jsonl>`

## Documentation

- API Spec: `docs/openapi.yaml`
- Event Schemas: `docs/event-schemas.md`
- Grafana Dashboard: `monitoring/grafana-dashboard.json`
- Kubernetes Manifests (Bonus): `k8s/`
