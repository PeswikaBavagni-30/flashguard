"""HTTP surface: incident list, approvals, Alertmanager webhook. The loop runs in a background thread.

Env:
  APP_URL, ADMIN_TOKEN        flash-sale service
  PLATFORM                    compose | kubernetes
  COMPOSE_PROJECT             compose project name (compose only)
  AGENT_MODE                  auto | approve | dry-run
  DIAGNOSER                   claude | rules (claude needs ANTHROPIC_API_KEY; falls back to rules otherwise)
"""
from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from .diagnosis import ClaudeDiagnoser, RuleDiagnoser
from .engine import Engine
from .evidence import AppClient
from .platform import ComposePlatform, KubernetesPlatform

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)


def build_engine() -> Engine:
    app = AppClient(os.environ.get("APP_URL", "http://app:8080"), os.environ.get("ADMIN_TOKEN", "admin-dev"),
                    os.environ.get("METRICS_URL"))
    platform = (KubernetesPlatform(os.environ.get("NAMESPACE", "flashsale"))
                if os.environ.get("PLATFORM") == "kubernetes"
                else ComposePlatform(os.environ.get("COMPOSE_PROJECT", "flashguard")))
    use_claude = os.environ.get("DIAGNOSER", "claude") == "claude" and os.environ.get("ANTHROPIC_API_KEY")
    diagnoser = ClaudeDiagnoser() if use_claude else RuleDiagnoser()
    return Engine(app, platform, diagnoser, mode=os.environ.get("AGENT_MODE", "auto"),
                  poll_seconds=float(os.environ.get("POLL_SECONDS", "5")),
                  sample_seconds=float(os.environ.get("SAMPLE_SECONDS", "4")),
                  journal=os.environ.get("JOURNAL", "/data/incidents.jsonl"))


engine: Engine | None = None


@asynccontextmanager
async def lifespan(_: FastAPI):
    global engine
    engine = build_engine()
    threading.Thread(target=engine.run_forever, daemon=True, name="incident-loop").start()
    yield
    engine.stop()


api = FastAPI(title="FlashGuard incident agent", lifespan=lifespan)


@api.get("/healthz")
def healthz():
    return {"ok": True, "diagnoser": engine.diagnoser.name, "mode": engine.mode}


@api.get("/incidents")
def incidents():
    return [i.model_dump(mode="json", exclude={"evidence"}) for i in reversed(engine.incidents)]


@api.get("/incidents/{incident_id}")
def incident(incident_id: str):
    found = next((i for i in engine.incidents if i.id == incident_id), None)
    if found is None:
        raise HTTPException(404, "no such incident")
    return found.model_dump(mode="json")


@api.post("/incidents/{incident_id}/approve")
def approve(incident_id: str):
    if not engine.approve(incident_id):
        raise HTTPException(409, "incident is not awaiting approval")
    return {"approved": incident_id}


@api.post("/alerts")
def alerts(payload: dict):
    """Alertmanager webhook. Firing alerts become signals for the same pipeline as polling."""
    names = [a["labels"]["alertname"] for a in payload.get("alerts", []) if a.get("status") == "firing"]
    threading.Thread(target=engine.submit_alerts, args=(names,), daemon=True).start()
    return {"received": names}
