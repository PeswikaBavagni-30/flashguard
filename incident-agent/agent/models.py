from __future__ import annotations

import time
import uuid
from enum import Enum

from pydantic import BaseModel, Field


class RootCause(str, Enum):
    STOCK_GATE_DRIFT = "STOCK_GATE_DRIFT"              # Redis stock count disagrees with Postgres
    STOCK_GATE_UNAVAILABLE = "STOCK_GATE_UNAVAILABLE"  # Redis down: every request falls through to Postgres
    EVENT_PIPELINE_DOWN = "EVENT_PIPELINE_DOWN"        # Kafka / outbox relay: paid orders not confirmed
    PAYMENT_PROVIDER_DEGRADED = "PAYMENT_PROVIDER_DEGRADED"  # external provider slow or failing
    INVENTORY_CORRUPTION = "INVENTORY_CORRUPTION"      # counters disagree with orders, or oversold
    BAD_RELEASE = "BAD_RELEASE"                        # a recent deploy introduced the problem
    UNKNOWN = "UNKNOWN"


class Action(str, Enum):
    RESYNC_GATE = "resync_gate"
    RESTART_REDIS = "restart_redis"
    RESTART_KAFKA = "restart_kafka"
    ROLLBACK_RELEASE = "rollback_release"
    ESCALATE = "escalate"  # page a human with the diagnosis; changes nothing


class Diagnosis(BaseModel):
    """What the diagnoser concludes. The action is only a recommendation: policy decides."""
    root_cause: RootCause
    confidence: float = Field(description="0.0-1.0: how strongly the evidence supports this root cause")
    recommended_action: Action
    evidence: list[str] = Field(description="the specific facts from the evidence that support the conclusion")
    reasoning: str = Field(description="two or three sentences: why this cause and not the alternatives")


class Evidence(BaseModel):
    collected_at: float
    signals: list[str]                      # what triggered the incident (violations / alert names)
    business: list[dict]                    # business-health reports for active sales
    metrics: dict[str, float]               # selected rates and gauges over the sampling window
    components: dict[str, str]              # redis / kafka / postgres / app -> running | stopped | unknown
    recent_release: dict | None = None      # k8s: rollout status; compose: None
    logs: list[str] = []                    # recent WARN / ERROR lines from the service


class Decision(BaseModel):
    action: Action
    mode: str          # auto | needs_approval | blocked | dry_run
    reason: str


class Incident(BaseModel):
    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:8])
    opened_at: float = Field(default_factory=time.time)
    status: str = "open"   # open | awaiting_approval | recovering | resolved | escalated | failed
    signals: list[str]
    evidence: Evidence | None = None
    diagnosis: Diagnosis | None = None
    diagnoser: str = ""
    decision: Decision | None = None
    actions_taken: list[str] = []
    timeline: list[str] = []
    resolved_at: float | None = None

    def log(self, msg: str) -> None:
        self.timeline.append(f"+{time.time() - self.opened_at:5.1f}s {msg}")
