"""Where the services run. The agent only touches the platform through these few operations."""
from __future__ import annotations

import json
import subprocess
import time
from abc import ABC, abstractmethod
from datetime import datetime, timezone

import httpx

COMPONENTS = ("app", "postgres", "redis", "kafka")


class Platform(ABC):
    @abstractmethod
    def component_states(self) -> dict[str, str]: ...

    @abstractmethod
    def restart(self, component: str) -> None: ...

    @abstractmethod
    def recent_logs(self, seconds: int = 90, limit: int = 30) -> list[str]: ...

    def recent_release(self) -> dict | None:
        return None

    def rollback_release(self) -> None:
        raise NotImplementedError("this platform has no release mechanism")


def important_lines(lines: list[str], limit: int) -> list[str]:
    markers = ("WARN", "ERROR", "Exception", '"warn', '"error')
    return [ln.strip()[:400] for ln in lines if any(m in ln for m in markers)][-limit:]


def demux_docker_logs(raw: bytes) -> str:
    """Docker multiplexes stdout/stderr with 8-byte frame headers when the container has no TTY."""
    out, i = [], 0
    while i + 8 <= len(raw) and raw[i] in (0, 1, 2):
        size = int.from_bytes(raw[i + 4:i + 8], "big")
        out.append(raw[i + 8:i + 8 + size])
        i += 8 + size
    return (b"".join(out) if out else raw).decode("utf-8", "replace")


class ComposePlatform(Platform):
    """Docker Compose via the Docker Engine API on the mounted socket (no docker CLI in the image)."""

    def __init__(self, project: str, socket: str = "/var/run/docker.sock"):
        self.project = project
        self.http = httpx.Client(transport=httpx.HTTPTransport(uds=socket), base_url="http://docker", timeout=30)

    def _container(self, service: str) -> dict | None:
        filters = json.dumps({"label": [f"com.docker.compose.project={self.project}",
                                        f"com.docker.compose.service={service}"]})
        found = self.http.get("/containers/json", params={"all": "true", "filters": filters}).json()
        return found[0] if found else None

    def component_states(self) -> dict[str, str]:
        out = {}
        for c in COMPONENTS:
            info = self._container(c)
            out[c] = "missing" if info is None else ("running" if info["State"] == "running" else "stopped")
        return out

    def restart(self, component: str) -> None:
        info = self._container(component)
        if info is None:
            raise RuntimeError(f"no container for {component}")
        self.http.post(f"/containers/{info['Id']}/restart", params={"t": 10}, timeout=90).raise_for_status()

    def recent_logs(self, seconds: int = 90, limit: int = 30) -> list[str]:
        info = self._container("app")
        if info is None:
            return []
        raw = self.http.get(f"/containers/{info['Id']}/logs", params={
            "stdout": 1, "stderr": 1, "since": int(time.time()) - seconds, "tail": 2000}).content
        return important_lines(demux_docker_logs(raw).splitlines(), limit)


class KubernetesPlatform(Platform):
    """kubectl against the flash-sale namespace (the agent's ServiceAccount is scoped to it)."""

    WORKLOADS = {"app": "rollout/flashsale", "postgres": "statefulset/postgres",
                 "redis": "deployment/redis", "kafka": "statefulset/kafka"}

    def __init__(self, namespace: str = "flashsale"):
        self.ns = namespace

    def _kubectl(self, *args: str, timeout: int = 60) -> str:
        return subprocess.run(["kubectl", "-n", self.ns, *args], check=True, capture_output=True,
                              text=True, timeout=timeout).stdout

    def component_states(self) -> dict[str, str]:
        out = {}
        for c, w in self.WORKLOADS.items():
            try:
                kind, name = w.split("/")
                status = json.loads(self._kubectl("get", kind, name, "-o", "json")).get("status", {})
                ready = status.get("readyReplicas") or status.get("availableReplicas") or 0
                out[c] = "running" if ready > 0 else "stopped"
            except Exception:  # noqa: BLE001 - "unknown" is a valid answer for evidence
                out[c] = "unknown"
        return out

    def restart(self, component: str) -> None:
        if component == "app":
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            self._kubectl("patch", "rollout", "flashsale", "--type", "merge", "-p",
                          json.dumps({"spec": {"restartAt": now}}))
        else:
            self._kubectl("rollout", "restart", self.WORKLOADS[component])

    def recent_logs(self, seconds: int = 90, limit: int = 30) -> list[str]:
        try:
            out = self._kubectl("logs", "-l", "app=flashsale", f"--since={seconds}s", "--tail=2000")
            return important_lines(out.splitlines(), limit)
        except Exception:  # noqa: BLE001
            return []

    def recent_release(self) -> dict | None:
        r = json.loads(self._kubectl("get", "rollout", "flashsale", "-o", "json"))
        st = r.get("status", {})
        return {"phase": st.get("phase"), "stableHash": st.get("stableRS"), "currentHash": st.get("currentPodHash"),
                "canaryInProgress": st.get("stableRS") != st.get("currentPodHash"),
                "image": r["spec"]["template"]["spec"]["containers"][0]["image"]}

    def rollback_release(self) -> None:
        # only an in-flight canary is aborted here (traffic back to stable)
        if (self.recent_release() or {}).get("canaryInProgress"):
            self._kubectl("patch", "rollout", "flashsale", "--subresource=status", "--type", "merge",
                          "-p", json.dumps({"status": {"abort": True}}))
        else:
            raise RuntimeError("no canary in flight; a finished release is reverted through git")
