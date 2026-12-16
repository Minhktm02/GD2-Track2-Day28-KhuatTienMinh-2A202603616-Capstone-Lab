#!/usr/bin/env python3
"""Idempotent bootstrap run by `make up`: virtual keys, deterministic DB seed, initial CDC & Docs publish."""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"


def load_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def http_req(url: str, method: str = "GET", headers: dict[str, str] | None = None, body: dict | None = None, timeout: float = 120.0) -> tuple[int, str]:
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = dict(headers or {})
    if raw is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=raw, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def ensure_virtual_key(litellm_url: str, master_key: str, alias: str, key: str, budget: float) -> None:
    c, _ = http_req(f"{litellm_url}/key/info?key={key}", headers={"Authorization": f"Bearer {master_key}"})
    if c == 200:
        return
    c, t = http_req(
        f"{litellm_url}/key/generate",
        "POST",
        {"Authorization": f"Bearer {master_key}"},
        {"key": key, "key_alias": alias, "max_budget": budget, "models": ["llm", "embed"]},
    )
    if c not in (200, 201):
        raise RuntimeError(f"Failed creating virtual key {alias}: HTTP {c} {t[:200]}")
    print(f"[bootstrap] Created LiteLLM virtual key '{alias}' (budget=${budget})")


def main() -> int:
    env = load_env(ENV_FILE)
    litellm_url = f"http://127.0.0.1:{env.get('PORT_LITELLM', '28108')}"
    pipeline_url = f"http://127.0.0.1:{env.get('PORT_PIPELINE', '28116')}"
    p_hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}

    # 1. LiteLLM virtual keys
    ensure_virtual_key(litellm_url, env["LITELLM_MASTER_KEY"], "agent-api", env["LITELLM_AGENT_KEY"], 1.0)
    ensure_virtual_key(litellm_url, env["LITELLM_MASTER_KEY"], "research-agent", env["LITELLM_RESEARCH_KEY"], 0.5)

    # 2. Deterministic DB seed + documents.json
    subprocess.run([sys.executable, str(ROOT / "scripts" / "seed-db.py")], check=True)

    # 3. Initial CDC pipeline publish (if changed)
    time.sleep(3)
    cb, tb = http_req(f"{pipeline_url}/steps/bronze", "POST", p_hdrs, {"airflow_run_id": "bootstrap-init"})
    if cb == 200 and json.loads(tb).get("changed"):
        for step in ("silver", "contract", "gold", "publish"):
            cs, ts = http_req(f"{pipeline_url}/steps/{step}", "POST", p_hdrs, {"airflow_run_id": "bootstrap-init"})
            if cs != 200:
                raise RuntimeError(f"Bootstrap step {step} failed: HTTP {cs} {ts[:200]}")
        print("[bootstrap] Initial CDC Gold publish completed.")
    else:
        print("[bootstrap] CDC Gold already up to date.")

    # 4. Initial Docs -> Qdrant embed (if changed)
    cdb, tdb = http_req(f"{pipeline_url}/steps/docs_bronze", "POST", p_hdrs, {"airflow_run_id": "bootstrap-docs"})
    if cdb == 200 and json.loads(tdb).get("changed"):
        for step in ("docs_silver", "docs_contract", "docs_embed"):
            cs, ts = http_req(f"{pipeline_url}/steps/{step}", "POST", p_hdrs, {"airflow_run_id": "bootstrap-docs"})
            if cs != 200:
                raise RuntimeError(f"Bootstrap step {step} failed: HTTP {cs} {ts[:200]}")
        print("[bootstrap] Initial Qdrant docs embedding completed.")
    else:
        print("[bootstrap] Qdrant docs already up to date.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
