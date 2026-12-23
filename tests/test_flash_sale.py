import concurrent.futures
import hashlib
import hmac
import json
import os
import time
import uuid
import httpx
import pytest

INVENTORY_URL = os.getenv("INVENTORY_URL", "http://localhost:8002")
CHECKOUT_URL = os.getenv("CHECKOUT_URL", "http://localhost:8003")
WEBHOOK_SECRET = os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")


def sign_webhook(body_bytes: bytes) -> str:
    ts = str(int(time.time()))
    sig = hmac.new(WEBHOOK_SECRET.encode(), f"{ts}.".encode() + body_bytes, hashlib.sha256).hexdigest()
    return f"t={ts}, v1={sig}"


@pytest.mark.integration
def test_zero_oversell_under_concurrency():
    users = [f"u-{i}" for i in range(50)]
    setup = httpx.post(
        f"{INVENTORY_URL}/api/eval/setup",
        json={"store_id": "store-test", "product_id": "prod-test", "stock": 5, "users": users},
        timeout=5.0,
    )
    assert setup.status_code == 200
    tokens = [u["token"] for u in setup.json()["users"]]

    def attempt_reserve(tok: str) -> int:
        r = httpx.post(
            f"{INVENTORY_URL}/api/cart/reserve",
            headers={"Authorization": f"Bearer {tok}"},
            json={"store_id": "store-test", "product_id": "prod-test", "qty": 1},
            timeout=5.0,
        )
        return r.status_code

    with concurrent.futures.ThreadPoolExecutor(max_workers=25) as ex:
        statuses = list(ex.map(attempt_reserve, tokens))

    assert statuses.count(200) == 5, f"Expected exactly 5 successes, got {statuses.count(200)}"
    assert all(s in (200, 409, 429) for s in statuses)


@pytest.mark.integration
def test_checkout_idempotency_and_signed_webhook():
    run_id = uuid.uuid4().hex
    store_id = f"store-idem-{run_id}"
    product_id = f"prod-idem-{run_id}"
    setup = httpx.post(
        f"{INVENTORY_URL}/api/eval/setup",
        json={"store_id": store_id, "product_id": product_id, "stock": 2, "users": ["u-idem"]},
        timeout=5.0,
    )
    tok = setup.json()["users"][0]["token"]
    res = httpx.post(
        f"{INVENTORY_URL}/api/cart/reserve",
        headers={"Authorization": f"Bearer {tok}"},
        json={"store_id": store_id, "product_id": product_id, "qty": 1},
        timeout=5.0,
    )
    res_id = res.json()["reservation_id"]

    headers = {"Authorization": f"Bearer {tok}", "Idempotency-Key": f"test-idem-key-{run_id}"}
    o1 = httpx.post(f"{CHECKOUT_URL}/api/checkout", headers=headers, json={"reservation_id": res_id}, timeout=5.0).json()
    o2 = httpx.post(f"{CHECKOUT_URL}/api/checkout", headers=headers, json={"reservation_id": res_id}, timeout=5.0).json()
    assert o1["id"] == o2["id"]

    # Invalid signature must return 401
    bad_body = json.dumps({"order_id": o1["id"], "status": "SUCCEEDED"}).encode()
    bad_resp = httpx.post(
        f"{CHECKOUT_URL}/api/payments/webhook",
        content=bad_body,
        headers={"Content-Type": "application/json", "x-signature": "t=1, v1=invalid"},
        timeout=5.0,
    )
    assert bad_resp.status_code == 401

    # Valid signature confirms the order
    good_resp = httpx.post(
        f"{CHECKOUT_URL}/api/payments/webhook",
        content=bad_body,
        headers={"Content-Type": "application/json", "x-signature": sign_webhook(bad_body)},
        timeout=5.0,
    )
    assert good_resp.status_code == 200
    assert good_resp.json()["status"] == "CONFIRMED"
