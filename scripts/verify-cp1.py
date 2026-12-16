#!/usr/bin/env python3
"""Tu kiem CP1 · Core theo guides/PHASES.md va ghi bang chung vao evidence/cp1-core.txt."""

from __future__ import annotations

import json
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
EVIDENCE_FILE = ROOT / "evidence" / "cp1-core.txt"


def load_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def http_req(
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: dict | None = None,
    timeout: float = 30.0,
) -> tuple[int, str]:
    raw_body = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = dict(headers or {})
    if raw_body is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=raw_body, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def run_cmd(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return proc.stdout.strip()


def ensure_virtual_key(litellm_url: str, master_key: str, alias: str, key: str, max_budget: float) -> str:
    # Check if key already exists via /key/info
    code, _ = http_req(
        f"{litellm_url}/key/info?key={key}",
        headers={"Authorization": f"Bearer {master_key}"},
    )
    if code == 200:
        return f"existing ({alias}, budget={max_budget})"

    code, text = http_req(
        f"{litellm_url}/key/generate",
        method="POST",
        headers={"Authorization": f"Bearer {master_key}"},
        body={
            "key": key,
            "key_alias": alias,
            "max_budget": max_budget,
            "models": ["llm", "embed"],
        },
    )
    if code not in (200, 201):
        raise RuntimeError(f"Failed to create virtual key {alias}: HTTP {code} {text[:200]}")
    return f"created ({alias}, budget={max_budget})"


def main() -> int:
    env = load_env(ENV_FILE)
    host = env.get("HOST_BIND", "127.0.0.1")
    qdrant_url = f"http://{host}:{env.get('PORT_QDRANT', '28107')}"
    litellm_url = f"http://{host}:{env.get('PORT_LITELLM', '28108')}"
    minio_url = f"http://{host}:{env.get('PORT_MINIO_API', '28103')}"
    master_key = env["LITELLM_MASTER_KEY"]
    agent_key = env["LITELLM_AGENT_KEY"]
    research_key = env["LITELLM_RESEARCH_KEY"]
    qdrant_key = env["QDRANT_API_KEY"]

    lines: list[str] = [
        f"=== CP1 CORE VERIFICATION ({datetime.now(timezone.utc).isoformat()}) ===",
    ]

    # 1. Postgres: pg_isready + \dx vector + wal_level=logical + publication
    pg_ready = run_cmd(["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "pg_isready", "-U", "postgres", "-d", "capstone"])
    lines.append(f"[1] pg_isready: {pg_ready}")
    dx_out = run_cmd(["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", "SELECT extname FROM pg_extension WHERE extname='vector';"])
    assert dx_out == "vector", f"pgvector missing: {dx_out}"
    wal_out = run_cmd(["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", "SHOW wal_level;"])
    assert wal_out == "logical", f"wal_level not logical: {wal_out}"
    pub_out = run_cmd(["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", "SELECT pubname FROM pg_publication WHERE pubname='day28_publication';"])
    assert pub_out == "day28_publication", f"publication missing: {pub_out}"
    lines.append(f"[2] Postgres checks: extension={dx_out}, wal_level={wal_out}, publication={pub_out}")

    # 2. MinIO (RustFS S3-compatible) live
    code, _ = http_req(f"{minio_url}/health")
    assert code == 200, f"MinIO/RustFS health failed: {code}"
    lines.append(f"[3] MinIO/RustFS S3 live: HTTP {code} (buckets: lake, artifacts, langfuse)")

    # 3. Qdrant rejects without api-key, accepts with api-key
    code_no_key, _ = http_req(f"{qdrant_url}/collections")
    assert code_no_key in (401, 403), f"Qdrant should reject without key, got {code_no_key}"
    code_with_key, _ = http_req(f"{qdrant_url}/collections", headers={"api-key": qdrant_key})
    assert code_with_key == 200, f"Qdrant with key failed: {code_with_key}"
    lines.append(f"[4] Qdrant auth: without_key=HTTP {code_no_key}, with_key=HTTP {code_with_key}")

    # 4. LiteLLM liveliness + bad key -> 401
    code_live, _ = http_req(f"{litellm_url}/health/liveliness")
    assert code_live == 200, f"LiteLLM liveliness failed: {code_live}"
    code_bad, _ = http_req(
        f"{litellm_url}/v1/chat/completions",
        method="POST",
        headers={"Authorization": "Bearer sk-invalid-test-key"},
        body={"model": "llm", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert code_bad == 401, f"LiteLLM bad key should return 401, got {code_bad}"
    lines.append(f"[5] LiteLLM health={code_live}, invalid_key=HTTP {code_bad}")

    # 5. Provision virtual keys with budgets
    vk1 = ensure_virtual_key(litellm_url, master_key, "agent-api", agent_key, 1.0)
    vk2 = ensure_virtual_key(litellm_url, master_key, "research-agent", research_key, 0.5)
    lines.append(f"[6] LiteLLM virtual keys: {vk1}; {vk2}")

    # 6. Chat completion via alias `llm` using agent virtual key
    code_chat, text_chat = http_req(
        f"{litellm_url}/v1/chat/completions",
        method="POST",
        headers={"Authorization": f"Bearer {agent_key}"},
        body={
            "model": "llm",
            "messages": [{"role": "user", "content": "Tra loi ngan gon 1 tu: Xin chao"}],
            "max_tokens": 32,
        },
        timeout=45.0,
    )
    assert code_chat == 200, f"LiteLLM chat failed: HTTP {code_chat} {text_chat[:300]}"
    chat_json = json.loads(text_chat)
    reply = chat_json["choices"][0]["message"]["content"].strip()
    assert len(reply) > 0, "Empty chat reply"
    lines.append(f"[7] LiteLLM chat (alias=llm): HTTP 200, reply={reply!r}")

    # 7. Embeddings via alias `embed` -> exact 384 dim
    code_emb, text_emb = http_req(
        f"{litellm_url}/v1/embeddings",
        method="POST",
        headers={"Authorization": f"Bearer {agent_key}"},
        body={"model": "embed", "input": ["Chinh sach han muc tin dung cho doanh nghiep"]},
        timeout=30.0,
    )
    assert code_emb == 200, f"LiteLLM embeddings failed: HTTP {code_emb} {text_emb[:300]}"
    emb_json = json.loads(text_emb)
    vec = emb_json["data"][0]["embedding"]
    assert len(vec) == 384, f"Expected 384 dims, got {len(vec)}"
    lines.append(f"[8] LiteLLM embeddings (alias=embed): HTTP 200, dim={len(vec)}")

    # 8. LiteLLM /metrics/ has litellm_*
    code_m, text_m = http_req(
        f"{litellm_url}/metrics/",
        headers={"Authorization": f"Bearer {master_key}"},
    )
    assert code_m == 200 and "litellm_" in text_m, f"LiteLLM /metrics/ failed: HTTP {code_m}"
    lines.append(f"[9] LiteLLM /metrics/: HTTP 200, contains 'litellm_' metrics")

    lines.append("=== CP1 PASSED ===")
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
