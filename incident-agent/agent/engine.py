"""The incident loop: detect -> collect evidence -> diagnose -> policy -> act -> verify."""
from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path

from .evidence import AppClient, EvidenceCollector, summarize_metrics
from .models import Action, Incident
from .platform import Platform
from .policy import decide

log = logging.getLogger(__name__)


class Detector:
    """Turns business invariants and a few metric rates into signals. A signal must persist across two
    polls to count, so a single in-flight blip never opens an incident."""

    def __init__(self, app: AppClient):
        self.app = app
        self._prev_metrics: dict[str, float] | None = None
        self._prev_t = 0.0
        self._prev_signals: set[str] = set()
        self.last_raw: set[str] = set()

    def raw_signals(self) -> set[str]:
        signals: set[str] = set()
        try:
            for r in self.app.business_health():
                signals.update(r.get("violations", []))
        except Exception:  # noqa: BLE001
            signals.add("BUSINESS_HEALTH_UNAVAILABLE")
        try:
            now, metrics = time.time(), self.app.metrics()
            if self._prev_metrics is not None and now - self._prev_t > 0.5:
                m = summarize_metrics(self._prev_metrics, metrics, now - self._prev_t)
                if m["stock_gate_bypassed_per_s"] > 0:
                    signals.add("STOCK_GATE_BYPASSED")
                if m["outbox_publish_failures_per_s"] > 0 or m["outbox_lag_seconds"] > 15:
                    signals.add("OUTBOX_BACKLOG")
                if m["payment_provider_avg_latency_s"] > 2:
                    signals.add("PAYMENT_PROVIDER_SLOW")
                if m["payments_per_s"] > 0.5 and m["payment_failure_ratio"] > 0.3:
                    signals.add("PAYMENT_FAILURES_HIGH")
                if m["http_5xx_ratio"] > 0.02:
                    signals.add("HTTP_5XX_HIGH")
            self._prev_metrics, self._prev_t = metrics, now
        except Exception:  # noqa: BLE001
            signals.add("METRICS_UNAVAILABLE")
        return signals

    def poll(self) -> set[str]:
        current = self.raw_signals()
        confirmed = current & self._prev_signals
        self._prev_signals = self.last_raw = current
        return confirmed


class Engine:
    def __init__(self, app: AppClient, platform: Platform, diagnoser, mode: str = "auto",
                 poll_seconds: float = 5.0, journal: str | None = None, sample_seconds: float = 4.0,
                 verify_timeout: float = 150.0):
        self.app, self.platform, self.diagnoser, self.mode = app, platform, diagnoser, mode
        self.detector = Detector(app)
        self.collector = EvidenceCollector(app, platform, sample_seconds)
        self.poll_seconds, self.verify_timeout = poll_seconds, verify_timeout
        self.incidents: list[Incident] = []
        self.journal = Path(journal) if journal else None
        self._lock = threading.Lock()
        self._approved = threading.Event()
        self._cooldown_until = 0.0
        self._stop = threading.Event()
        self.armed = False
        self._clean_polls = 0

    # ------------------------------------------------------------------ loop

    def active(self) -> Incident | None:
        return next((i for i in self.incidents if i.status in ("open", "awaiting_approval", "recovering", "failed",
                                                                "escalated")), None)

    def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                self.tick()
            except Exception:  # noqa: BLE001 - the agent must survive anything the platform throws at it
                log.exception("agent tick failed")
            self._stop.wait(self.poll_seconds)

    def stop(self) -> None:
        self._stop.set()

    def tick(self) -> None:
        signals = self.detector.poll()
        if not self.armed:
            # never act on a system not yet seen healthy: during a cold boot everything looks broken
            self._clean_polls = 0 if self.detector.last_raw else self._clean_polls + 1
            self.armed = self._clean_polls >= 2
            return
        current = self.active()
        if current is not None:
            if current.status in ("escalated", "failed") and not signals:
                current.status, current.resolved_at = "resolved", time.time()
                current.log("signals cleared after escalation (resolved by a human)")
                self._persist(current)
                self._cooldown_until = time.time() + 15
            return
        if signals and time.time() >= self._cooldown_until:
            self.handle(sorted(signals))

    def submit_alerts(self, names: list[str]) -> Incident | None:
        """Alertmanager webhook entry point (Kubernetes); same pipeline as polling."""
        if not self.armed or self.active() is not None or not names:
            return None
        return self.handle(sorted(set(names)))

    # ------------------------------------------------------------------ incident pipeline

    def handle(self, signals: list[str]) -> Incident:
        inc = Incident(signals=signals)
        with self._lock:
            self.incidents.append(inc)
        inc.log(f"opened on {signals}")
        inc.evidence = self.collector.collect(signals)
        inc.log("evidence collected")
        t = time.time()
        inc.diagnosis = self.diagnoser.diagnose(inc.evidence)
        inc.diagnoser = self.diagnoser.name
        d = inc.diagnosis
        inc.log(f"diagnosed {d.root_cause.value} (conf {d.confidence:.2f}) -> {d.recommended_action.value} "
                f"in {time.time() - t:.1f}s")
        inc.decision = decide(d, inc.evidence, self.mode)
        inc.log(f"policy: {inc.decision.mode}: {inc.decision.reason}")

        if inc.decision.mode == "needs_approval":
            inc.status = "awaiting_approval"
            self._persist(inc)
            self._approved.clear()
            if not self._approved.wait(timeout=600):
                inc.status = "escalated"
                inc.log("no approval within 10 min; escalated")
                self._persist(inc)
                return inc
            inc.log("approved by operator")
        if inc.decision.mode == "dry_run":
            inc.status = "escalated"
            self._persist(inc)
            return inc
        if inc.decision.action == Action.ESCALATE:
            inc.status = "escalated"
            inc.log("escalated to on-call with diagnosis (no automatic action)")
            self._persist(inc)
            return inc

        inc.status = "recovering"
        try:
            self.execute(inc.decision.action, inc)
        except Exception as e:  # noqa: BLE001
            inc.status = "failed"
            inc.log(f"action failed: {e}; escalated")
            self._persist(inc)
            return inc
        self.verify(inc)
        return inc

    def approve(self, incident_id: str) -> bool:
        inc = next((i for i in self.incidents if i.id == incident_id), None)
        if inc is None or inc.status != "awaiting_approval":
            return False
        self._approved.set()
        return True

    # ------------------------------------------------------------------ actions

    def execute(self, action: Action, inc: Incident) -> None:
        if action == Action.RESYNC_GATE:
            self._resync_drifting(inc)
        elif action == Action.RESTART_REDIS:
            self.platform.restart("redis")
            inc.actions_taken.append("restart redis")
            inc.log("redis restarted")
            self._wait_for(lambda: self.platform.component_states().get("redis") == "running", 60)
            time.sleep(3)
            self._resync_all(inc)   # the gate may have missed decrements/give-backs while down
        elif action == Action.RESTART_KAFKA:
            self.platform.restart("kafka")
            inc.actions_taken.append("restart kafka")
            inc.log("kafka restarted")
        elif action == Action.ROLLBACK_RELEASE:
            self.platform.rollback_release()
            inc.actions_taken.append("rollback release")
            inc.log("release rolled back")

    def _resync_drifting(self, inc: Incident) -> None:
        for r in self.app.business_health():
            if set(r.get("violations", [])) & {"REDIS_BEHIND", "REDIS_AHEAD"}:
                out = self.app.resync_gate(r["saleId"])
                inc.actions_taken.append(f"resync gate sale {r['saleId']}")
                inc.log(f"resync sale {r['saleId']}: {out}")

    def _resync_all(self, inc: Incident) -> None:
        for r in self.app.business_health():
            out = self.app.resync_gate(r["saleId"])
            inc.actions_taken.append(f"resync gate sale {r['saleId']}")
            inc.log(f"resync sale {r['saleId']}: {out}")

    @staticmethod
    def _wait_for(cond, timeout: float) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if cond():
                    return True
            except Exception:  # noqa: BLE001
                pass
            time.sleep(2)
        return False

    def verify(self, inc: Incident) -> None:
        """Healthy = no signals on two consecutive polls. Otherwise the action did not work: escalate."""
        deadline, clean, followed_up = time.time() + self.verify_timeout, 0, False
        self.detector = Detector(self.app)   # fresh debounce state after the change
        while time.time() < deadline:
            time.sleep(self.poll_seconds)
            remaining = self.detector.raw_signals()
            clean = clean + 1 if not remaining else 0
            # a recovery that leaves only stock drift behind (restarts disturb the gate) gets one low-risk
            # follow-up resync, under the same precondition the policy uses
            drift_only = remaining and remaining <= {"REDIS_AHEAD", "REDIS_BEHIND"}
            if drift_only and not followed_up and time.time() - inc.opened_at > 30                     and self.platform.component_states().get("redis") == "running":
                followed_up = True
                inc.log(f"residual {sorted(remaining)} after recovery: follow-up resync")
                self._resync_drifting(inc)
            if clean >= 2:
                inc.status, inc.resolved_at = "resolved", time.time()
                inc.log("verified healthy: business invariants and metrics clean")
                self._cooldown_until = time.time() + 15
                self._persist(inc)
                return
        inc.status = "failed"
        inc.log(f"still unhealthy after {self.verify_timeout:.0f}s ({sorted(self.detector.raw_signals())}); escalated")
        self._persist(inc)

    def _persist(self, inc: Incident) -> None:
        if self.journal:
            with self.journal.open("a", encoding="utf-8") as f:
                f.write(json.dumps(inc.model_dump(mode="json")) + "\n")
