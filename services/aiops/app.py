import os
import httpx
import json
from fastapi import FastAPI
from pydantic import BaseModel

PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
LOKI_URL = os.getenv("LOKI_URL", "http://loki:3100")
app = FastAPI(title="Blinkut AI Ops Copilot")


class QueryReq(BaseModel):
    question: str


async def prom_query(expr: str):
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            r = await client.get(f"{PROMETHEUS_URL}/api/v1/query", params={"query": expr})
            return r.json().get("data", {}).get("result", [])
    except httpx.RequestError as exc:
        return {"error": str(exc)}


async def loki_query(query: str):
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            r = await client.get(
                f"{LOKI_URL}/loki/api/v1/query_range",
                params={"query": query, "limit": 20},
            )
            r.raise_for_status()
            return r.json().get("data", {}).get("result", [])
    except httpx.HTTPError as exc:
        return {"error": str(exc)}


@app.post("/api/aiops/ask")
async def ask_aiops(req: QueryReq):
    r429 = await prom_query('sum(inventory_requests_total{status="429"})')
    r409 = await prom_query('sum(inventory_requests_total{status="409"})')
    r200 = await prom_query('sum(inventory_requests_total{status="200"})')
    wr = await prom_query('inventory_waiting_room_size')
    checkout_failed = await prom_query('sum(checkout_orders_total{status="FAILED"})')
    checkout_confirmed = await prom_query('sum(checkout_orders_total{status="CONFIRMED"})')
    logs = await loki_query('{container=~".*checkout.*"} |= "error"')

    def metric_value(result):
        if isinstance(result, dict) or not result:
            return 0
        return int(float(result[0]["value"][1]))

    c429 = metric_value(r429)
    c409 = metric_value(r409)
    c200 = metric_value(r200)
    wr_sz = metric_value(wr)
    failed = metric_value(checkout_failed)
    confirmed = metric_value(checkout_confirmed)
    log_entries = [] if isinstance(logs, dict) else [
        entry[1]
        for stream in logs
        for entry in stream.get("values", [])
    ]
    samples = []
    for line in log_entries[:5]:
        try:
            samples.append(json.loads(line) if line.startswith("{") else line)
        except json.JSONDecodeError:
            samples.append(line)

    return {
        "answer": (
            f"Checkout metrics show {failed} failed and {confirmed} confirmed orders. "
            f"Inventory shows {c200} successful reservations, {c409} sold-out responses, "
            f"and {c429} load-shed responses; waiting room size is {wr_sz}. "
            f"Loki returned {len(log_entries)} checkout error log entries."
        ),
        "evidence": {
            "inventory_200": c200,
            "inventory_409": c409,
            "inventory_429": c429,
            "waiting_room_size": wr_sz,
            "checkout_failed": failed,
            "checkout_confirmed": confirmed,
            "checkout_error_logs": samples,
        },
    }
