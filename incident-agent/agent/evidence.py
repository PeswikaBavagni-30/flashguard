"""Collects a compact, factual snapshot for the diagnoser. No interpretation happens here."""
from __future__ import annotations

import re
import time

import httpx

from .models import Evidence
from .platform import Platform

_LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)')
_KEPT_LABELS = re.compile(r'(outcome|status|state|area)="([^"]*)"')


def parse_prometheus(text: str) -> dict[str, float]:
    """name{kept labels} -> value, summed over every other label."""
    out: dict[str, float] = {}
    for line in text.splitlines():
        m = _LINE.match(line)
        if not m:
            continue
        name, labels, raw = m.group(1), m.group(2) or "", m.group(3)
        kept = sorted(_KEPT_LABELS.findall(labels))
        key = name + ("{" + ",".join(f"{k}={v}" for k, v in kept) + "}" if kept else "")
        try:
            out[key] = out.get(key, 0.0) + float(raw)
        except ValueError:
            pass
    return out


class AppClient:
    def __init__(self, base_url: str, admin_token: str, metrics_url: str | None = None):
        # several pods: scraping through the Service alternates between them, so rates would compare
        # different pods. Prometheus federation returns every pod; parse_prometheus sums them.
        self.metrics_url = metrics_url or "/actuator/prometheus"
        self.http = httpx.Client(base_url=base_url, timeout=10, headers={"X-Admin-Token": admin_token})

    def business_health(self) -> list[dict]:
        r = self.http.get("/api/admin/business-health")
        r.raise_for_status()
        return r.json()

    def metrics(self) -> dict[str, float]:
        return parse_prometheus(self.http.get(self.metrics_url).raise_for_status().text)

    def resync_gate(self, sale_id: int, attempts: int = 10) -> dict:
        """503 means the service has not reconnected to Redis yet: wait and retry rather than guess."""
        for i in range(attempts):
            r = self.http.post(f"/api/sales/{sale_id}/resync-gate")
            if r.status_code != 503 or i == attempts - 1:
                r.raise_for_status()
                return r.json()
            time.sleep(2)
        raise RuntimeError("unreachable")


def _delta(a: dict, b: dict, key: str) -> float:
    return max(0.0, b.get(key, 0.0) - a.get(key, 0.0))


def summarize_metrics(before: dict[str, float], after: dict[str, float], window: float) -> dict[str, float]:
    def total(prefix: str, where=lambda k: True) -> float:
        return sum(_delta(before, after, k) for k in after if k.startswith(prefix) and where(k))

    pay_ok = _delta(before, after, "flashsale_payment_total{outcome=success}")
    pay_fail = _delta(before, after, "flashsale_payment_total{outcome=failed}")
    pay_n = _delta(before, after, "flashsale_payment_provider_seconds_count")
    pay_sum = _delta(before, after, "flashsale_payment_provider_seconds_sum")
    http_all = total("http_server_requests_seconds_count")
    http_5xx = total("http_server_requests_seconds_count", lambda k: "status=5" in k)
    return {
        "window_seconds": round(window, 1),
        "purchases_per_s": round(total("flashsale_purchase_total") / window, 2),
        "http_5xx_ratio": round(http_5xx / http_all, 4) if http_all else 0.0,
        "payments_per_s": round((pay_ok + pay_fail) / window, 2),
        "payment_failure_ratio": round(pay_fail / (pay_ok + pay_fail), 3) if pay_ok + pay_fail else 0.0,
        "payment_provider_avg_latency_s": round(pay_sum / pay_n, 3) if pay_n else 0.0,
        "stock_gate_bypassed_per_s": round(_delta(before, after, "flashsale_stock_gate_bypassed_total") / window, 2),
        "outbox_publish_failures_per_s": round(
            _delta(before, after, "flashsale_outbox_publish_failures_total") / window, 2),
        "outbox_published_per_s": round(_delta(before, after, "flashsale_outbox_published_total") / window, 2),
        "outbox_lag_seconds": after.get("flashsale_outbox_lag_seconds", 0.0),
        "db_connections_pending": after.get("hikaricp_connections_pending", 0.0),
    }


def slim_report(r: dict) -> dict:
    keys = ("saleId", "total", "available", "reservedCounter", "soldCounter", "unitsHeldByOrders",
            "unitsSoldByOrders", "oversoldUnits", "inventoryMismatchUnits", "stuckPaymentPending",
            "paidAwaitingConfirmation", "redisStock", "redisDrift", "violations")
    return {k: r[k] for k in keys if k in r}


class EvidenceCollector:
    def __init__(self, app: AppClient, platform: Platform, sample_seconds: float = 4.0):
        self.app, self.platform, self.sample_seconds = app, platform, sample_seconds

    def collect(self, signals: list[str]) -> Evidence:
        t0 = time.time()
        before = _safe(self.app.metrics, {})
        time.sleep(self.sample_seconds)
        after = _safe(self.app.metrics, {})
        reports = _safe(self.app.business_health, [])
        flagged = [r for r in reports if r.get("violations")]
        return Evidence(
            collected_at=t0,
            signals=signals,
            business=[slim_report(r) for r in (flagged or reports[:3])],
            metrics=summarize_metrics(before, after, time.time() - t0) if before and after
            else {"metrics_unavailable": 1.0},
            components=_safe(self.platform.component_states, {}),
            recent_release=_safe(self.platform.recent_release, None),
            logs=_safe(self.platform.recent_logs, []),
        )


def _safe(fn, default):
    try:
        return fn()
    except Exception:  # noqa: BLE001 - missing evidence is itself evidence; never crash the agent
        return default
