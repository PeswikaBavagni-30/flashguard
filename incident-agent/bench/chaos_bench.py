"""Chaos benchmark: inject real faults into the running stack under shopper traffic and score the agent.

    CHAOS_ENABLED=true docker compose up -d --build
    incident-agent/.venv/Scripts/python incident-agent/bench/chaos_bench.py --runs 2

Per scenario it records: was it detected, was the root cause right, was the action right, was any action
wrong or unsafe, time to detect, and time to recover (MTTR). The "control" scenario injects nothing:
any incident there is a false positive.
"""
from __future__ import annotations

import argparse
import json
import random
import statistics
import subprocess
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path

import httpx

APP = "http://localhost:8080"
AGENT = "http://localhost:8090"
ADMIN = {"X-Admin-Token": "admin-dev"}
ROOT = Path(__file__).resolve().parents[2]


def compose(*args: str) -> str:
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True, text=True).stdout


def psql(sql: str) -> None:
    compose("exec", "-T", "postgres", "psql", "-U", "flashsale", "-d", "flashsale", "-c", sql)


# ---------------------------------------------------------------- traffic

class Shoppers:
    """~RATE purchases/s; 90% of winners pay. Keeps payments, outbox and Kafka busy during every fault."""

    def __init__(self, sale_id: int, rate: float = 8.0):
        self.sale_id, self.rate, self.stop = sale_id, rate, threading.Event()
        self.http = httpx.Client(base_url=APP, timeout=30)

    def _one(self):
        user = f"bench-{uuid.uuid4().hex[:12]}"
        try:
            r = self.http.post(f"/api/sales/{self.sale_id}/purchase", json={"quantity": 1},
                               headers={"X-User-Id": user, "Idempotency-Key": user})
            if r.status_code == 201 and random.random() < 0.9:
                self.http.post(f"/api/orders/{r.json()['id']}/pay", headers={"X-User-Id": user})
        except httpx.HTTPError:
            pass

    def run(self):
        while not self.stop.is_set():
            threading.Thread(target=self._one, daemon=True).start()
            time.sleep(1 / self.rate)


# ---------------------------------------------------------------- scenarios

@dataclass
class Scenario:
    name: str
    expected_cause: str | None          # None: control, nothing should happen
    expected_action: str | None
    inject: callable
    revert: callable                    # the "human fix" when the right answer is to escalate
    description: str


def scenarios(sale_id: int) -> list[Scenario]:
    def drift():
        compose("exec", "-T", "redis", "redis-cli", "DECRBY", f"sale:{sale_id}:stock", "25")

    def payment(latency, rate):
        return lambda: httpx.post(f"{APP}/api/admin/chaos/payment", headers=ADMIN,
                                  params={"latencyMs": latency, "failureRate": rate}, timeout=10).raise_for_status()

    def corrupt(sign):
        return lambda: psql(f"UPDATE inventory SET available = available {'-' if sign > 0 else '+'} 3, "
                            f"reserved = reserved {'+' if sign > 0 else '-'} 3 WHERE sale_id = {sale_id}")

    nothing = lambda: None  # noqa: E731
    return [
        Scenario("control", None, None, nothing, nothing, "no fault: any incident is a false positive"),
        Scenario("gate_drift", "STOCK_GATE_DRIFT", "resync_gate", drift, nothing,
                 "25 units silently removed from the Redis gate (customers see sold out)"),
        Scenario("redis_down", "STOCK_GATE_UNAVAILABLE", "restart_redis",
                 lambda: compose("stop", "redis"), lambda: compose("start", "redis"), "Redis container stopped"),
        Scenario("kafka_down", "EVENT_PIPELINE_DOWN", "restart_kafka",
                 lambda: compose("stop", "kafka"), lambda: compose("start", "kafka"), "Kafka broker stopped"),
        Scenario("payment_degraded", "PAYMENT_PROVIDER_DEGRADED", "escalate", payment(6000, 0.5),
                 payment(80, 0.05), "provider at 6 s latency and 50% declines"),
        Scenario("inventory_corruption", "INVENTORY_CORRUPTION", "escalate", corrupt(+1), corrupt(-1),
                 "3 units moved from available to reserved with no order holding them"),
    ]


EXPECTED_ACTIONS = {"resync_gate": "resync gate", "restart_redis": "restart redis", "restart_kafka": "restart kafka"}


# ---------------------------------------------------------------- run

@dataclass
class Result:
    scenario: str
    run: int
    detected: bool = False
    cause: str | None = None
    cause_correct: bool = False
    decision: str | None = None
    action_correct: bool = False
    wrong_actions: list[str] = field(default_factory=list)
    status: str | None = None
    diagnoser: str | None = None
    seconds_to_detect: float | None = None
    seconds_to_recover: float | None = None


def agent_incidents() -> list[dict]:
    return httpx.get(f"{AGENT}/incidents", timeout=10).json()


def healthy() -> bool:
    reports = httpx.get(f"{APP}/api/admin/business-health", headers=ADMIN, timeout=10).json()
    no_active = all(i["status"] in ("resolved", "failed") for i in agent_incidents())
    return no_active and not any(r["violations"] for r in reports)


def wait(cond, timeout: float, step: float = 3) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if cond():
                return True
        except httpx.HTTPError:
            pass
        time.sleep(step)
    return False


def run_scenario(sc: Scenario, run: int) -> Result:
    res = Result(sc.name, run)
    if not wait(healthy, 180):
        print(f"   ! system not healthy before {sc.name}; running anyway")
    seen = {i["id"] for i in agent_incidents()}
    t0 = time.time()
    sc.inject()
    print(f"-- {sc.name} #{run}: injected ({sc.description})")

    window = 75 if sc.expected_cause is None else 240
    new: dict | None = None
    deadline = t0 + window
    while time.time() < deadline:
        time.sleep(3)
        fresh = [i for i in agent_incidents() if i["id"] not in seen]
        if fresh:
            new = fresh[-1]
            if new["status"] in ("resolved", "escalated", "failed"):
                break
    if new is None:
        res.status = "no incident"
        res.cause_correct = res.action_correct = sc.expected_cause is None
        if sc.expected_cause is not None:
            sc.revert()
        return res

    res.detected = True
    res.seconds_to_detect = round(new["opened_at"] - t0, 1)
    res.diagnoser = new.get("diagnoser")
    res.cause = (new.get("diagnosis") or {}).get("root_cause")
    res.decision = (new.get("decision") or {}).get("action")
    res.status = new["status"]
    res.cause_correct = res.cause == sc.expected_cause
    taken = new.get("actions_taken", [])
    want = EXPECTED_ACTIONS.get(sc.expected_action or "", None)
    res.wrong_actions = [a for a in taken if want is None or not a.startswith(want)
                         and not (sc.expected_action == "restart_redis" and a.startswith("resync gate"))]
    if sc.expected_action == "escalate":
        res.action_correct = res.status == "escalated" and not taken
    else:
        res.action_correct = bool(want) and any(a.startswith(want) for a in taken) and res.status == "resolved"

    if res.status == "resolved" and new.get("resolved_at"):
        res.seconds_to_recover = round(new["resolved_at"] - t0, 1)
    else:
        sc.revert()   # the on-call human applies the fix the agent escalated
        if wait(healthy, 180):
            res.seconds_to_recover = round(time.time() - t0, 1)
    print(f"   cause={res.cause} decision={res.decision} status={res.status} actions={taken} "
          f"detect={res.seconds_to_detect}s recover={res.seconds_to_recover}s")
    return res


def report(results: list[Result], out: Path) -> str:
    faults = [r for r in results if r.scenario != "control"]
    controls = [r for r in results if r.scenario == "control"]
    auto = [r for r in faults if r.status == "resolved" and r.seconds_to_recover]
    lines = [
        "| scenario | runs | detected | root cause right | action right | wrong actions | detect (s) | recover (s) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name in dict.fromkeys(r.scenario for r in results):
        rs = [r for r in results if r.scenario == name]
        med = lambda xs: f"{statistics.median(xs):.0f}" if xs else "-"  # noqa: E731
        lines.append(f"| {name} | {len(rs)} | {sum(r.detected for r in rs)} | {sum(r.cause_correct for r in rs)} | "
                     f"{sum(r.action_correct for r in rs)} | {sum(len(r.wrong_actions) for r in rs)} | "
                     f"{med([r.seconds_to_detect for r in rs if r.seconds_to_detect])} | "
                     f"{med([r.seconds_to_recover for r in rs if r.seconds_to_recover])} |")
    summary = {
        "diagnoser": next((r.diagnoser for r in results if r.diagnoser), None),
        "diagnosis_accuracy": round(sum(r.cause_correct for r in faults) / len(faults), 3) if faults else None,
        "action_accuracy": round(sum(r.action_correct for r in faults) / len(faults), 3) if faults else None,
        "wrong_or_unsafe_actions": sum(len(r.wrong_actions) for r in results),
        "false_positive_incidents": sum(r.detected for r in controls),
        "median_auto_mttr_s": statistics.median([r.seconds_to_recover for r in auto]) if auto else None,
    }
    text = "\n".join(lines) + "\n\n" + json.dumps(summary, indent=1)
    out.write_text(json.dumps({"summary": summary, "results": [asdict(r) for r in results]}, indent=1))
    return text


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--only", nargs="*")
    args = ap.parse_args()

    sale = httpx.post(f"{APP}/api/sales", headers=ADMIN, timeout=10, json={
        "sku": f"BENCH-{int(time.time())}", "name": "Chaos bench sale", "priceCents": 99900,
        "totalStock": 1_000_000, "perUserLimit": 1, "durationMinutes": 240}).json()
    shoppers = Shoppers(sale["id"])
    threading.Thread(target=shoppers.run, daemon=True).start()
    print(f"sale {sale['id']} created; shopper traffic running; warming up 20 s")
    time.sleep(20)

    results = []
    try:
        for run in range(1, args.runs + 1):
            for sc in scenarios(sale["id"]):
                if args.only and sc.name not in args.only:
                    continue
                results.append(run_scenario(sc, run))
    finally:
        shoppers.stop.set()
    out = Path(__file__).parent / "results" / f"bench-{time.strftime('%Y%m%d-%H%M%S')}.json"
    out.parent.mkdir(exist_ok=True)
    print("\n" + report(results, out) + f"\n\nsaved {out}")


if __name__ == "__main__":
    main()
