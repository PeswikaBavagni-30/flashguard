"""Pure unit tests: the rule diagnoser and the safety policy (no services needed)."""
from agent.diagnosis import RuleDiagnoser
from agent.evidence import parse_prometheus, summarize_metrics
from agent.models import Action, Diagnosis, Evidence, RootCause
from agent.platform import demux_docker_logs
from agent.policy import decide

RUNNING = {"app": "running", "postgres": "running", "redis": "running", "kafka": "running"}


def ev(violations=(), metrics=None, components=None, release=None):
    return Evidence(collected_at=0, signals=list(violations),
                    business=[{"saleId": 1, "violations": list(violations), "redisDrift": -3}],
                    metrics=metrics or {}, components={**RUNNING, **(components or {})}, recent_release=release)


def diag(action, conf=0.95, cause=RootCause.UNKNOWN):
    return Diagnosis(root_cause=cause, confidence=conf, recommended_action=action, evidence=[], reasoning="")


rules = RuleDiagnoser()


def test_drift_with_redis_up_is_resynced():
    d = rules.diagnose(ev(["REDIS_BEHIND"]))
    assert (d.root_cause, d.recommended_action) == (RootCause.STOCK_GATE_DRIFT, Action.RESYNC_GATE)


def test_dead_redis_wins_over_the_drift_it_causes():
    d = rules.diagnose(ev(["REDIS_BEHIND"], components={"redis": "stopped"}))
    assert d.root_cause == RootCause.STOCK_GATE_UNAVAILABLE


def test_dead_kafka_explains_confirmation_lag():
    d = rules.diagnose(ev(["CONFIRMATION_LAG"], components={"kafka": "stopped"}))
    assert (d.root_cause, d.recommended_action) == (RootCause.EVENT_PIPELINE_DOWN, Action.RESTART_KAFKA)


def test_slow_provider_is_escalated_not_fixed():
    d = rules.diagnose(ev([], metrics={"payment_provider_avg_latency_s": 6.0}))
    assert (d.root_cause, d.recommended_action) == (RootCause.PAYMENT_PROVIDER_DEGRADED, Action.ESCALATE)


def test_corruption_is_escalated():
    assert rules.diagnose(ev(["INVENTORY_MISMATCH"])).recommended_action == Action.ESCALATE


def test_low_risk_confident_action_runs_automatically():
    assert decide(diag(Action.RESYNC_GATE), ev(["REDIS_BEHIND"])).mode == "auto"


def test_policy_blocks_an_action_the_evidence_does_not_support():
    # an (LLM) diagnosis says "restart kafka" but kafka is healthy and nothing is lagging
    d = decide(diag(Action.RESTART_KAFKA, 0.99), ev(["REDIS_BEHIND"]))
    assert (d.mode, d.action) == ("blocked", Action.ESCALATE)


def test_medium_risk_needs_high_confidence():
    d = decide(diag(Action.RESTART_REDIS, 0.7), ev([], components={"redis": "stopped"}))
    assert d.mode == "needs_approval"


def test_approve_mode_never_acts_alone():
    assert decide(diag(Action.RESYNC_GATE), ev(["REDIS_BEHIND"]), mode="approve").mode == "needs_approval"


def test_rollback_needs_a_release_in_flight():
    assert decide(diag(Action.ROLLBACK_RELEASE), ev([])).mode == "blocked"
    assert decide(diag(Action.ROLLBACK_RELEASE), ev([], release={"canaryInProgress": True})).mode == "auto"


def test_metric_parsing_and_rates():
    a = parse_prometheus('flashsale_payment_total{application="x",outcome="success"} 10\n'
                         'flashsale_payment_total{outcome="failed"} 0\n# HELP x\n')
    b = parse_prometheus('flashsale_payment_total{application="x",outcome="success"} 12\n'
                         'flashsale_payment_total{outcome="failed"} 8\n')
    m = summarize_metrics(a, b, 2.0)
    assert m["payments_per_s"] == 5.0 and m["payment_failure_ratio"] == 0.8


def test_docker_log_demux():
    frame = b"\x01\x00\x00\x00\x00\x00\x00\x06hello\n"
    assert demux_docker_logs(frame * 2) == "hello\nhello\n"


def test_drift_during_a_canary_blames_the_release():
    e = ev(["REDIS_BEHIND"], release={"canaryInProgress": True, "phase": "Progressing"})
    d = rules.diagnose(e)
    assert d.root_cause == RootCause.BAD_RELEASE and decide(d, e).action == Action.ROLLBACK_RELEASE


class _App:
    broken = True

    def business_health(self):
        if self.broken:
            raise RuntimeError("booting")
        return [{"saleId": 1, "violations": []}]

    def metrics(self):
        return {}


def test_agent_never_acts_before_it_has_seen_a_healthy_system():
    from agent.engine import Engine
    app = _App()
    e = Engine(app, None, rules)
    for _ in range(5):
        e.tick()
    assert e.incidents == [] and not e.armed and e.submit_alerts(["X"]) is None
    app.broken = False
    for _ in range(3):
        e.tick()
    assert e.armed


def test_backlog_with_a_healthy_broker_never_restarts_kafka():
    e = ev(["CONFIRMATION_LAG"])
    assert rules.diagnose(e).recommended_action == Action.ESCALATE
    assert decide(diag(Action.RESTART_KAFKA, 0.99), e).mode == "blocked"
