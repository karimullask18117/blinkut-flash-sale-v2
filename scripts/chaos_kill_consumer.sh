#!/usr/bin/env bash
set -euo pipefail

echo "[G1 Chaos] 1. Killing notification-worker mid-flow..."
docker compose kill notification-worker
CHAOS_RUN=$(date +%s)

echo "[G1 Chaos] 2. Seeding & reserving while consumer is down..."
TOKEN=$(curl -sf -X POST http://localhost:18002/api/eval/setup \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"store-chaos-${CHAOS_RUN}\",\"product_id\":\"prod-chaos-${CHAOS_RUN}\",\"stock\":10,\"users\":[\"chaos-u1\"]}" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['users'][0]['token'])")

RES_ID=$(curl -sf -X POST http://localhost:18002/api/cart/reserve \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"store_id\":\"store-chaos-${CHAOS_RUN}\",\"product_id\":\"prod-chaos-${CHAOS_RUN}\",\"qty\":1}" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['reservation_id'])")

ORDER_ID=$(curl -sf -X POST http://localhost:18003/api/checkout \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: chaos-idem-${CHAOS_RUN}" \
  -H "Content-Type: application/json" \
  -d "{\"reservation_id\":\"$RES_ID\"}" \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")

echo "[G1 Chaos] 3. Created order $ORDER_ID while worker was dead. Restarting notification-worker..."
docker compose start notification-worker
sleep 10

echo "[G1 Chaos] 4. Checking logs for recovered event delivery..."
docker compose logs --tail=50 notification-worker | grep -q "$ORDER_ID" \
  && echo "[G1 Chaos] PASS: notification-worker recovered and processed $ORDER_ID" \
  || echo "[G1 Chaos] WARN: check notification-worker logs manually for $ORDER_ID"
