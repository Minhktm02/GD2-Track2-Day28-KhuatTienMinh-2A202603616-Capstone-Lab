#!/usr/bin/env python3
"""Cho cac service san sang theo tung profile (tranh treo `docker compose up --wait` voi one-shot container)."""

from __future__ import annotations

import argparse
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"


def load_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not path.exists():
        return data
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def http_ok(url: str, headers: dict[str, str] | None = None, timeout: float = 3.0) -> bool:
    req = urllib.request.Request(url, headers=headers or {}, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 400
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def build_checks(env: dict[str, str]) -> dict[str, list[tuple[str, str, dict[str, str]]]]:
    host = env.get("HOST_BIND", "127.0.0.1")
    qdrant_key = env.get("QDRANT_API_KEY", "")
    qdrant_headers = {"api-key": qdrant_key} if qdrant_key else {}

    return {
        "core": [
            ("minio", f"http://{host}:{env.get('PORT_MINIO_API', '28103')}/minio/health/live", {}),
            ("qdrant", f"http://{host}:{env.get('PORT_QDRANT', '28107')}/collections", qdrant_headers),
            ("litellm", f"http://{host}:{env.get('PORT_LITELLM', '28108')}/health/liveliness", {}),
        ],
        "data": [
            ("connect", f"http://{host}:{env.get('PORT_CONNECT', '28115')}/connectors", {}),
            ("pipeline", f"http://{host}:{env.get('PORT_PIPELINE', '28116')}/health", {}),
            ("airflow", f"http://{host}:{env.get('PORT_AIRFLOW', '28102')}/health", {}),
        ],
        "agents": [
            ("mcp-data", f"http://{host}:{env.get('PORT_MCP_DATA', '28112')}/health", {}),
            ("mcp-knowledge", f"http://{host}:{env.get('PORT_MCP_KNOWLEDGE', '28113')}/health", {}),
            ("mcp-actions", f"http://{host}:{env.get('PORT_MCP_ACTIONS', '28114')}/health", {}),
            ("research-agent", f"http://{host}:{env.get('PORT_RESEARCH_AGENT', '28111')}/health", {}),
            ("agent-api", f"http://{host}:{env.get('PORT_AGENT_API', '28101')}/health", {}),
        ],
        "observability": [
            ("prometheus", f"http://{host}:{env.get('PORT_PROMETHEUS', '28106')}/-/healthy", {}),
            ("grafana", f"http://{host}:{env.get('PORT_GRAFANA', '28105')}/api/health", {}),
            ("langfuse-web", f"http://{host}:{env.get('PORT_LANGFUSE', '28109')}/api/public/health", {}),
        ],
    }


def wait_for(profile: str, timeout_s: int, interval_s: float) -> int:
    env = load_env(ENV_FILE)
    all_checks = build_checks(env)
    targets = (
        [item for grp in all_checks.values() for item in grp]
        if profile == "all"
        else all_checks[profile]
    )

    pending = {name: (url, headers) for name, url, headers in targets}
    deadline = time.monotonic() + timeout_s

    print(f"[wait-ready] Cho profile '{profile}' ({len(pending)} endpoint, timeout {timeout_s}s)...")
    while pending and time.monotonic() < deadline:
        for name in list(pending.keys()):
            url, headers = pending[name]
            if http_ok(url, headers=headers):
                print(f"  [OK] {name} ({url})")
                pending.pop(name)
        if pending:
            time.sleep(interval_s)

    if pending:
        print("[wait-ready] HET THOI GIAN, cac service chua san sang:")
        for name, (url, _) in pending.items():
            print(f"  [FAIL] {name} ({url})")
        return 1

    print(f"[wait-ready] Profile '{profile}' da san sang.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--profile",
        choices=["core", "data", "agents", "observability", "all"],
        default="all",
    )
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--interval", type=float, default=3.0)
    args = parser.parse_args()
    return wait_for(args.profile, args.timeout, args.interval)


if __name__ == "__main__":
    sys.exit(main())
