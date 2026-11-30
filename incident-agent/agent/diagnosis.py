"""Two diagnosers with the same contract: Evidence -> Diagnosis.

RuleDiagnoser is the deterministic baseline (and the fallback when Claude is unavailable or declines).
ClaudeDiagnoser reads the same evidence and returns a schema-validated Diagnosis via structured outputs.
"""
from __future__ import annotations

import json
import logging

from .models import Action, Diagnosis, Evidence, RootCause

log = logging.getLogger(__name__)


def _violations(ev: Evidence) -> set[str]:
    return {v for r in ev.business for v in r.get("violations", [])}


class RuleDiagnoser:
    name = "rules"

    def diagnose(self, ev: Evidence) -> Diagnosis:
        v, m, c = _violations(ev), ev.metrics, ev.components
        facts: list[str] = []

        def d(cause, action, conf, why):
            return Diagnosis(root_cause=cause, recommended_action=action, confidence=conf, evidence=facts,
                             reasoning=why)

        rel = ev.recent_release or {}
        infra_up = all(c.get(x) == "running" for x in ("redis", "kafka", "postgres"))
        if rel.get("canaryInProgress") and rel.get("phase") != "Degraded" and infra_up and (
                v & {"REDIS_BEHIND", "INVENTORY_MISMATCH", "OVERSOLD"} or m.get("http_5xx_ratio", 0) > 0.02):
            facts += [f"canary {rel.get('currentHash')} in flight", f"violations={sorted(v)}",
                      f"5xx ratio={m.get('http_5xx_ratio')}", "all infrastructure running"]
            return d(RootCause.BAD_RELEASE, Action.ROLLBACK_RELEASE, 0.85,
                     "The problem appeared while a canary is taking traffic and all infrastructure is healthy.")
        if c.get("redis") not in (None, "running") or m.get("stock_gate_bypassed_per_s", 0) > 0:
            facts += [f"redis={c.get('redis')}", f"gate bypassed/s={m.get('stock_gate_bypassed_per_s')}"]
            return d(RootCause.STOCK_GATE_UNAVAILABLE, Action.RESTART_REDIS, 0.9,
                     "The Redis stock gate is unreachable, so every purchase falls through to Postgres.")
        if v & {"OVERSOLD", "INVENTORY_MISMATCH"}:
            facts += [f"violations={sorted(v)}"]
            return d(RootCause.INVENTORY_CORRUPTION, Action.ESCALATE, 0.9,
                     "Inventory counters disagree with orders; repairing data needs a human.")
        if (c.get("kafka") not in (None, "running") or m.get("outbox_publish_failures_per_s", 0) > 0
                or "CONFIRMATION_LAG" in v or m.get("outbox_lag_seconds", 0) > 15):
            facts += [f"kafka={c.get('kafka')}", f"outbox failures/s={m.get('outbox_publish_failures_per_s')}",
                      f"outbox lag={m.get('outbox_lag_seconds')}s", f"violations={sorted(v)}"]
            broker_fault = c.get("kafka") not in (None, "running") or m.get("outbox_publish_failures_per_s", 0) > 0
            return d(RootCause.EVENT_PIPELINE_DOWN, Action.RESTART_KAFKA if broker_fault else Action.ESCALATE, 0.85,
                     "Order events are not reaching Kafka, so paid orders are not confirmed.")
        if (m.get("payment_provider_avg_latency_s", 0) > 2 or m.get("payment_failure_ratio", 0) > 0.3
                or "STUCK_PAYMENTS" in v):
            facts += [f"provider latency={m.get('payment_provider_avg_latency_s')}s",
                      f"failure ratio={m.get('payment_failure_ratio')}", f"violations={sorted(v)}"]
            return d(RootCause.PAYMENT_PROVIDER_DEGRADED, Action.ESCALATE, 0.8,
                     "The external payment provider is slow or failing; nothing inside the system can fix it.")
        if v & {"REDIS_BEHIND", "REDIS_AHEAD"}:
            facts += [f"violations={sorted(v)}"] + [f"sale {r['saleId']} drift={r.get('redisDrift')}"
                                                     for r in ev.business if r.get("redisDrift")]
            return d(RootCause.STOCK_GATE_DRIFT, Action.RESYNC_GATE, 0.9,
                     "Redis disagrees with Postgres while both are up: rebuild the gate from Postgres.")
        facts += [f"signals={ev.signals}"]
        return d(RootCause.UNKNOWN, Action.ESCALATE, 0.3, "No known failure pattern matches the evidence.")


SYSTEM_PROMPT = """You are the on-call diagnosis step of FlashGuard, a reliability system for a flash-sale \
service (Spring Boot, Postgres as source of truth, a Redis "stock gate" that answers sold-out fast, a transactional \
outbox relaying order events to Kafka, a consumer that confirms paid orders, and an external payment provider).

You receive one evidence snapshot (business-invariant reports, metrics over a few seconds, component states, the \
release status on Kubernetes, recent warning and error logs). Pick the single root cause that best explains ALL of \
the evidence, and recommend one action. Code outside you decides whether the action runs, so be calibrated: \
confidence is the probability you are right, not how serious the incident is.

Root causes:
- STOCK_GATE_DRIFT: Redis stock count disagrees with Postgres (REDIS_BEHIND / REDIS_AHEAD) while Redis is up.
- STOCK_GATE_UNAVAILABLE: Redis down or unreachable (gate bypassed, connection errors). Postgres still prevents \
oversell, but load moves to the database.
- EVENT_PIPELINE_DOWN: order events not reaching Kafka or not consumed (outbox publish failures, outbox lag, \
CONFIRMATION_LAG, Kafka connection errors).
- PAYMENT_PROVIDER_DEGRADED: the external provider is slow or failing (provider latency, failure ratio, \
STUCK_PAYMENTS). Not fixable from inside the system.
- INVENTORY_CORRUPTION: counters disagree with orders (INVENTORY_MISMATCH) or OVERSOLD. Data repair needs a human.
- BAD_RELEASE: the problem started with a release that is still rolling out or just finished.
- UNKNOWN: nothing fits well.

Actions:
- resync_gate: rebuild the Redis stock count from Postgres. Safe; fixes STOCK_GATE_DRIFT.
- restart_redis: restart Redis then resync the gate. For STOCK_GATE_UNAVAILABLE.
- restart_kafka: restart the Kafka broker. For EVENT_PIPELINE_DOWN, only if the broker is down or publishing \
fails; a consumer backlog with a healthy broker is escalated.
- rollback_release: abort or undo the latest release. For BAD_RELEASE.
- escalate: page a human with your diagnosis; changes nothing. For PAYMENT_PROVIDER_DEGRADED, \
INVENTORY_CORRUPTION, UNKNOWN, or whenever no action above would fix the cause.

Symptoms cascade: a dead Redis can also produce drift; a dead Kafka also produces confirmation lag. Prefer the \
upstream cause. In "evidence", quote the specific numbers and states you relied on."""


class ClaudeDiagnoser:
    name = "claude"

    def __init__(self, model: str = "claude-opus-5-5", effort: str = "medium"):
        import anthropic  # imported lazily so the rules-only mode needs no API credentials
        self.client = anthropic.Anthropic()
        self.model, self.effort = model, effort
        self.fallback = RuleDiagnoser()

    def diagnose(self, ev: Evidence) -> Diagnosis:
        import anthropic
        try:
            response = self.client.messages.parse(
                model=self.model,
                max_tokens=16000,
                system=SYSTEM_PROMPT,
                output_config={"effort": self.effort},
                messages=[{"role": "user", "content": "Evidence snapshot:\n" + json.dumps(
                    ev.model_dump(exclude={"collected_at"}), indent=1)}],
                output_format=Diagnosis,
            )
        except anthropic.APIConnectionError as e:
            log.warning("Claude unreachable, using rules: %s", e)
            return self._fallback(ev, "claude unreachable")
        except anthropic.RateLimitError as e:
            log.warning("Claude rate limited, using rules: %s", e)
            return self._fallback(ev, "claude rate limited")
        except anthropic.APIStatusError as e:
            log.warning("Claude API error %s, using rules: %s", e.status_code, e)
            return self._fallback(ev, f"claude error {e.status_code}")
        if response.stop_reason == "refusal" or response.parsed_output is None:
            return self._fallback(ev, f"claude returned no diagnosis ({response.stop_reason})")
        return response.parsed_output

    def _fallback(self, ev: Evidence, why: str) -> Diagnosis:
        d = self.fallback.diagnose(ev)
        d.reasoning = f"[rules fallback: {why}] {d.reasoning}"
        return d
