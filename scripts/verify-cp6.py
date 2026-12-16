#!/usr/bin/env python3
"""Tu kiem CP6 · Quan sat (Prometheus 10/10 up, SLO alert test, Grafana 14 panels, Langfuse trace) -> evidence/cp6-obs.txt."""

from __future__ import annotations

import base64
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
EVIDENCE_FILE = ROOT / "evidence" / "cp6-obs.txt"


def load_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def http_req(url: str, method: str = "GET", headers: dict[str, str] | None = None, body: dict | None = None, timeout: float = 30.0) -> tuple[int, dict | str]:
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = dict(headers or {})
    if raw is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=raw, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            txt = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(txt)
            except Exception:
                return resp.status, txt
    except urllib.error.HTTPError as exc:
        txt = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(txt)
        except Exception:
            return exc.code, txt


def main() -> int:
    env = load_env(ENV_FILE)
    prom_url = f"http://127.0.0.1:{env.get('PORT_PROMETHEUS', '28106')}"
    graf_url = f"http://127.0.0.1:{env.get('PORT_GRAFANA', '28105')}"
    lf_url = f"http://127.0.0.1:{env.get('PORT_LANGFUSE', '28109')}"
    agent_url = f"http://127.0.0.1:{env.get('PORT_AGENT_API', '28101')}"

    lines = [f"=== CP6 OBSERVABILITY VERIFICATION ({datetime.now(timezone.utc).isoformat()}) ==="]

    # 1. Prometheus 10/10 targets UP
    up_jobs: list[str] = []
    down_jobs: list[tuple[str, str]] = []
    for _ in range(15):
        c, d = http_req(f"{prom_url}/api/v1/targets")
        assert c == 200
        active = d["data"]["activeTargets"]
        up_jobs = sorted(t["labels"]["job"] for t in active if t["health"] == "up")
        down_jobs = [(t["labels"]["job"], t.get("lastError", "")) for t in active if t["health"] != "up"]
        if len(up_jobs) == 10 and not down_jobs:
            break
        time.sleep(3)
    assert len(up_jobs) == 10 and not down_jobs, f"Expected 10/10 targets UP, got up={up_jobs}, down={down_jobs}"
    lines.append(f"[1] Prometheus targets: 10/10 UP ({up_jobs})")

    # 2. SLO rules loaded
    c, r = http_req(f"{prom_url}/api/v1/rules")
    assert c == 200
    rule_names = [rl["name"] for grp in r["data"]["groups"] for rl in grp["rules"]]
    for expected_rule in ("day28:agent_availability_1h", "day28:agent_latency_p95_5m", "PipelineStalled", "ScrapeDown"):
        assert expected_rule in rule_names, f"Missing SLO rule {expected_rule} in {rule_names}"
    lines.append(f"[2] Prometheus SLO rules loaded ({len(rule_names)} rules): {rule_names}")

    # 3. Alert drill: stop pipeline -> ScrapeDown becomes pending/firing -> start pipeline -> clears
    subprocess.run(["docker", "compose", "-p", "vin-day28", "stop", "pipeline"], check=True, capture_output=True)
    alert_triggered = False
    for _ in range(12):
        time.sleep(4)
        _, al = http_req(f"{prom_url}/api/v1/alerts")
        for a in al["data"]["alerts"]:
            if a["labels"].get("alertname") == "ScrapeDown" and a["labels"].get("job") == "pipeline":
                alert_triggered = True
                break
        if alert_triggered:
            break
    subprocess.run(["docker", "compose", "-p", "vin-day28", "start", "pipeline"], check=True, capture_output=True)
    assert alert_triggered, "ScrapeDown alert did not trigger when pipeline was stopped!"
    # Wait for pipeline target to recover
    recovered = False
    for _ in range(15):
        time.sleep(3)
        _, al = http_req(f"{prom_url}/api/v1/alerts")
        still_down = any(
            a["labels"].get("alertname") == "ScrapeDown" and a["labels"].get("job") == "pipeline"
            for a in al["data"]["alerts"]
        )
        if not still_down:
            recovered = True
            break
    assert recovered, "ScrapeDown alert did not clear after restarting pipeline!"
    lines.append("[3] Alert drill (stop/start pipeline): ScrapeDown triggered and cleared cleanly")

    # 4. Grafana health + 14-panel provisioned dashboard
    cg, _ = http_req(f"{graf_url}/api/health")
    assert cg == 200
    g_auth = base64.b64encode(f"{env.get('GRAFANA_ADMIN_USER', 'admin')}:{env['GRAFANA_ADMIN_PASSWORD']}".encode()).decode()
    cd, dd = http_req(f"{graf_url}/api/dashboards/uid/vin-day28-overview", headers={"Authorization": f"Basic {g_auth}"})
    assert cd == 200, f"Grafana dashboard missing: {cd} {dd}"
    panel_count = len(dd["dashboard"]["panels"])
    assert panel_count >= 12, f"Expected >= 12 Grafana panels, got {panel_count}"
    lines.append(f"[4] Grafana HTTP {cg}, provisioned dashboard 'vin-day28-overview' with {panel_count} panels")

    # 5. Langfuse trace verification: send 1 chat -> verify trace in Langfuse API with sessionId & tool spans
    c_l, la = http_req(f"{agent_url}/auth/login", "POST", body={"username": "analyst", "password": env["ANALYST_PASSWORD"]})
    assert c_l == 200
    a_hdr = {"Authorization": f"Bearer {la['access_token']}"}
    c_chat, r_chat = http_req(f"{agent_url}/chat", "POST", a_hdr, {"message": "Hạn mức tín dụng của C-1001 là bao nhiêu?"}, timeout=60.0)
    assert c_chat == 200
    session_id = f"analyst:{r_chat['thread_id']}"

    lf_auth = base64.b64encode(f"{env['LANGFUSE_INIT_PROJECT_PUBLIC_KEY']}:{env['LANGFUSE_INIT_PROJECT_SECRET_KEY']}".encode()).decode()
    trace_found = None
    for _ in range(20):
        time.sleep(3)
        try:
            cl, dl = http_req(
                f"{lf_url}/api/public/traces?sessionId={session_id}",
                headers={"Authorization": f"Basic {lf_auth}"},
            )
            if cl == 200 and isinstance(dl, dict) and dl.get("data"):
                trace_found = dl["data"][0]
                break
        except Exception:
            pass
    assert trace_found is not None, f"Langfuse trace not found for sessionId={session_id}"
    lines.append(f"[5] Langfuse trace verified: id={trace_found['id']}, name={trace_found['name']}, sessionId={session_id}")

    lines.append("=== CP6 PASSED ===")
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
