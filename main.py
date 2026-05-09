
import asyncio
import uuid
import time
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from contextlib import asynccontextmanager


# ─── In-memory state ─────────────────────────────────────────────────────────

config = {
    "check_interval_seconds": 60,
    "request_timeout_ms": 5000
}

proxies: dict[str, dict] = {}
alerts: list[dict] = []
webhooks: dict[str, str] = {}
integrations: list[dict] = []

metrics_store = {
    "total_checks": 0,
    "webhook_deliveries": 0
}

alert_lock = asyncio.Lock()
monitor_task: Optional[asyncio.Task] = None


# ─── Pydantic models ─────────────────────────────────────────────────────────

class ConfigBody(BaseModel):
    check_interval_seconds: int
    request_timeout_ms: int

class ProxiesBody(BaseModel):
    proxies: list[str]
    replace: bool = False

class WebhookBody(BaseModel):
    url: str

class IntegrationBody(BaseModel):
    type: str
    webhook_url: str
    username: str = "ProxyWatch"
    events: list[str] = ["alert.fired", "alert.resolved"]


# ─── Utilities ───────────────────────────────────────────────────────────────

def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_unix() -> int:
    return int(time.time())


def extract_proxy_id(url: str) -> str:
    return url.rstrip("/").split("/")[-1]


def get_active_alert() -> Optional[dict]:
    return next((a for a in alerts if a["status"] == "active"), None)


def compute_pool_stats():
    total = len(proxies)
    down_ids = [pid for pid, p in proxies.items() if p["status"] == "down"]
    up_count = sum(1 for p in proxies.values() if p["status"] == "up")
    failure_rate = len(down_ids) / total if total else 0.0
    return total, up_count, len(down_ids), down_ids, failure_rate


# ─── HTTP probe ──────────────────────────────────────────────────────────────

async def probe_proxy(proxy_id: str):
    proxy = proxies.get(proxy_id)
    if not proxy:
        return

    timeout_s = config["request_timeout_ms"] / 1000
    checked_at = now_iso()

    try:
        async with httpx.AsyncClient(timeout=timeout_s) as client:
            resp = await client.get(proxy["url"])
        status = "up" if 200 <= resp.status_code < 500 else "down"
    except Exception:
        status = "down"

    metrics_store["total_checks"] += 1

    proxy["status"] = status
    proxy["last_checked_at"] = checked_at
    proxy["total_checks"] += 1

    if status == "down":
        proxy["consecutive_failures"] += 1
    else:
        proxy["consecutive_failures"] = 0
        proxy["up_checks"] += 1

    proxy["history"].append({
        "checked_at": checked_at,
        "status": status
    })


# ─── Alert engine ────────────────────────────────────────────────────────────

async def evaluate_alerts():
    async with alert_lock:
        total, up, down, down_ids, rate = compute_pool_stats()
        active = get_active_alert()

        if rate >= 0.2:
            if not active:
                alert = {
                    "alert_id": "alert-" + uuid.uuid4().hex[:6],
                    "status": "active",
                    "failure_rate": round(rate, 6),
                    "total_proxies": total,
                    "failed_proxies": down,
                    "failed_proxy_ids": down_ids,
                    "threshold": 0.2,
                    "fired_at": now_iso(),
                    "resolved_at": None,
                    "message": "Proxy pool failure rate exceeded threshold",
                }
                alerts.append(alert)
        else:
            if active:
                active["status"] = "resolved"
                active["resolved_at"] = now_iso()


# ─── Lifespan ────────────────────────────────────────────────────────────────

async def monitor_loop():
    while True:
        await asyncio.sleep(config["check_interval_seconds"])
        if proxies:
            await asyncio.gather(*[probe_proxy(p) for p in proxies])
            await evaluate_alerts()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global monitor_task
    monitor_task = asyncio.create_task(monitor_loop())
    yield
    if monitor_task:
        monitor_task.cancel()


app = FastAPI(title="ProxyMaze'26", version="1.0.0", lifespan=lifespan)


# ─── Endpoints ───────────────────────────────────────────────────────────────

@app.get("/")
def home():
    return {"message": "ProxyMaze API is running"}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/config")
async def set_config(body: ConfigBody):
    config.update(body.dict())
    return config


@app.get("/config")
async def get_config():
    return config


@app.post("/proxies", status_code=201)
async def add_proxies(body: ProxiesBody):
    if body.replace:
        proxies.clear()

    result = []

    for url in body.proxies:
        pid = extract_proxy_id(url)

        if pid not in proxies:
            proxies[pid] = {
                "id": pid,
                "url": url,
                "status": "pending",
                "last_checked_at": None,
                "consecutive_failures": 0,
                "total_checks": 0,
                "up_checks": 0,
                "history": [],
            }

        result.append({
            "id": pid,
            "url": url,
            "status": proxies[pid]["status"]
        })

    return {"accepted": len(result), "proxies": result}


@app.get("/proxies")
def list_proxies():
    total, up, down, _, rate = compute_pool_stats()

    return {
        "total": total,
        "up": up,
        "down": down,
        "failure_rate": round(rate, 6),
        "proxies": list(proxies.values())
    }


@app.delete("/proxies", status_code=204)
def delete_proxies():
    proxies.clear()


@app.get("/alerts")
def list_alerts():
    return alerts


@app.post("/webhooks", status_code=201)
def register_webhook(body: WebhookBody):
    wh_id = "wh-" + uuid.uuid4().hex[:6]
    webhooks[wh_id] = body.url
    return {"webhook_id": wh_id}


@app.post("/integrations", status_code=201)
def register_integration(body: IntegrationBody):
    integ = {
        "id": "integ-" + uuid.uuid4().hex[:6],
        **body.dict()
    }
    integrations.append(integ)
    return {"integration_id": integ["id"]}


@app.get("/metrics")
def get_metrics():
    return metrics_store