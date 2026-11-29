"""Risk-based recovery policy. The diagnoser recommends; this code decides.

Each action has a risk level and a precondition that must hold in the *evidence*, independent of what the
diagnoser claims. This keeps a wrong or over-confident diagnosis from taking a harmful action.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable

from .models import Action, Decision, Diagnosis, Evidence


def _violations(ev: Evidence) -> set[str]:
    return {v for r in ev.business for v in r.get("violations", [])}


@dataclass(frozen=True)
class ActionSpec:
    risk: str                                  # none | low | medium
    min_confidence: float                      # below this: ask a human
    precondition: Callable[[Evidence], bool]   # must be true in the evidence, or the action is blocked
    precondition_text: str


CATALOG: dict[Action, ActionSpec] = {
    Action.RESYNC_GATE: ActionSpec(
        "low", 0.6,
        lambda ev: bool(_violations(ev) & {"REDIS_BEHIND", "REDIS_AHEAD"}) and ev.components.get("redis") == "running",
        "a sale reports REDIS_BEHIND/REDIS_AHEAD and Redis is running"),
    Action.RESTART_REDIS: ActionSpec(
        "medium", 0.8,
        lambda ev: ev.components.get("redis") != "running" or ev.metrics.get("stock_gate_bypassed_per_s", 0) > 0,
        "Redis is not running or the gate is being bypassed"),
    Action.RESTART_KAFKA: ActionSpec(
        "medium", 0.8,
        lambda ev: ev.components.get("kafka") != "running" or ev.metrics.get("outbox_publish_failures_per_s", 0) > 0
        or "CONFIRMATION_LAG" in _violations(ev),
        "Kafka is not running, outbox publishing fails, or paid orders are unconfirmed"),
    Action.ROLLBACK_RELEASE: ActionSpec(
        "medium", 0.8,
        lambda ev: bool(ev.recent_release) and (ev.recent_release.get("canaryInProgress")
                                                or ev.recent_release.get("phase") == "Degraded"),
        "a release is in progress or degraded"),
    Action.ESCALATE: ActionSpec("none", 0.0, lambda ev: True, "always allowed"),
}


def decide(diagnosis: Diagnosis, evidence: Evidence, mode: str = "auto") -> Decision:
    action = diagnosis.recommended_action
    spec = CATALOG[action]
    if not spec.precondition(evidence):
        return Decision(action=Action.ESCALATE, mode="blocked",
                        reason=f"{action.value} blocked: precondition failed ({spec.precondition_text}); escalating")
    if action == Action.ESCALATE:
        return Decision(action=action, mode="auto", reason="no safe automatic fix; paging a human")
    if mode == "dry-run":
        return Decision(action=action, mode="dry_run", reason="dry-run: would execute")
    if mode == "approve" or diagnosis.confidence < spec.min_confidence:
        return Decision(action=action, mode="needs_approval",
                        reason=f"{spec.risk} risk, confidence {diagnosis.confidence:.2f} "
                               f"(auto needs >= {spec.min_confidence}) or approval mode")
    return Decision(action=action, mode="auto",
                    reason=f"{spec.risk} risk, confidence {diagnosis.confidence:.2f} >= {spec.min_confidence}, "
                           f"precondition holds ({spec.precondition_text})")
