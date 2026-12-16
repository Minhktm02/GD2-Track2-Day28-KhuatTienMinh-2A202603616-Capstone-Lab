#!/usr/bin/env python3
"""Tu kiem CP4 · JWT, 3 MCP servers, LiteLLM /mcp, A2A research-agent -> evidence/cp4-mcp-a2a.txt."""

from __future__ import annotations

import base64
import hashlib
import hmac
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
EVIDENCE_FILE = ROOT / "evidence" / "cp4-mcp-a2a.txt"


def load_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def make_jwt(secret: str, sub: str, role: str, ttl: int = 300) -> str:
    def b64u(b: bytes) -> str:
        return base64.urlsafe_b64encode(b).rstrip(b"=").decode("ascii")

    now = int(time.time())
    hdr = b64u(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    pld = b64u(json.dumps({"iss": "vin-day28", "sub": sub, "role": role, "iat": now, "exp": now + ttl}, separators=(",", ":")).encode())
    sig = b64u(hmac.new(secret.encode(), f"{hdr}.{pld}".encode(), hashlib.sha256).digest())
    return f"{hdr}.{pld}.{sig}"


def http_req(url: str, method: str = "GET", headers: dict[str, str] | None = None, body: dict | None = None, timeout: float = 45.0) -> tuple[int, str]:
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


def mcp_call(url: str, method: str, params: dict, token: str | None = None) -> tuple[int, dict]:
    hdrs = {"Authorization": f"Bearer {token}"} if token else {}
    c, t = http_req(url, "POST", hdrs, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    try:
        return c, json.loads(t)
    except Exception:
        return c, {"raw": t}


def psql(sql: str) -> str:
    return subprocess.run(
        ["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", sql],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


def main() -> int:
    env = load_env(ENV_FILE)
    secret = env["JWT_SECRET"]
    viewer_jwt = make_jwt(secret, "viewer", "viewer")
    analyst_jwt = make_jwt(secret, "analyst", "analyst")

    u_data = f"http://127.0.0.1:{env.get('PORT_MCP_DATA', '28112')}/mcp"
    u_know = f"http://127.0.0.1:{env.get('PORT_MCP_KNOWLEDGE', '28113')}/mcp"
    u_act = f"http://127.0.0.1:{env.get('PORT_MCP_ACTIONS', '28114')}/mcp"
    u_a2a = f"http://127.0.0.1:{env.get('PORT_RESEARCH_AGENT', '28111')}"

    lines = [f"=== CP4 MCP + RBAC + A2A VERIFICATION ({datetime.now(timezone.utc).isoformat()}) ==="]

    # 1. tools/list across 3 MCP servers
    all_tools = []
    for u in (u_data, u_know, u_act):
        c, res = mcp_call(u, "tools/list", {})
        assert c == 200, f"tools/list failed on {u}: {c} {res}"
        all_tools.extend(t["name"] for t in res["result"]["tools"])
    expected_tools = {
        "describe_dataset", "read_crm", "read_erp", "query_gold", "get_lineage",
        "search_documents", "get_document", "create_credit_request",
    }
    assert expected_tools.issubset(set(all_tools)), f"Missing tools: {expected_tools - set(all_tools)}"
    lines.append(f"[1] MCP tools/list OK ({len(all_tools)} tools): {all_tools}")

    # 2. Viewer RBAC enforcement directly on MCP servers
    c_crm, r_crm = mcp_call(u_data, "tools/call", {"name": "read_crm", "arguments": {"account_id": "C-1001"}}, viewer_jwt)
    assert c_crm == 200 and r_crm["result"]["structuredContent"]["count"] == 1
    c_erp_v, _ = mcp_call(u_data, "tools/call", {"name": "read_erp", "arguments": {"account_id": "C-1001"}}, viewer_jwt)
    assert c_erp_v == 403, f"Viewer should get 403 on read_erp, got {c_erp_v}"
    c_act_v, _ = mcp_call(
        u_act, "tools/call",
        {"name": "create_credit_request", "arguments": {"account_id": "C-1001", "requested_vnd": 100000000, "reason": "test", "idempotency_key": "cp4-viewer-denied-key"}},
        viewer_jwt,
    )
    assert c_act_v == 403, f"Viewer should get 403 on create_credit_request, got {c_act_v}"
    c_doc_v, _ = mcp_call(u_know, "tools/call", {"name": "get_document", "arguments": {"doc_id": "DOC-CREDIT-05"}}, viewer_jwt)
    assert c_doc_v == 403, f"Viewer should get 403 on analyst-only DOC-CREDIT-05, got {c_doc_v}"
    lines.append("[2] Direct MCP RBAC verified: viewer read_crm=200, read_erp=403, create_credit_request=403, analyst-doc=403")

    # 3. Analyst ERP + idempotent create_credit_request (2 calls -> 1 row)
    c_erp_a, r_erp_a = mcp_call(u_data, "tools/call", {"name": "read_erp", "arguments": {"account_id": "C-1001", "kind": "orders", "limit": 5}}, analyst_jwt)
    assert c_erp_a == 200 and r_erp_a["result"]["isError"] is False

    idem_key = "cp4-idem-verify-key-0001"
    args_req = {"account_id": "C-1001", "requested_vnd": 150000000, "reason": "CP4 idempotency test", "idempotency_key": idem_key}
    c1, r1 = mcp_call(u_act, "tools/call", {"name": "create_credit_request", "arguments": args_req}, analyst_jwt)
    c2, r2 = mcp_call(u_act, "tools/call", {"name": "create_credit_request", "arguments": args_req}, analyst_jwt)
    assert c1 == 200 and c2 == 200
    s1 = r1["result"]["structuredContent"]
    s2 = r2["result"]["structuredContent"]
    assert s1["request_id"] == s2["request_id"] and s2["idempotent_replay"] is True
    cnt = int(psql(f"SELECT count(*) FROM erp.credit_requests WHERE idempotency_key='{idem_key}';"))
    assert cnt == 1, f"Expected 1 row in erp.credit_requests, got {cnt}"
    psql(f"DELETE FROM erp.credit_requests WHERE idempotency_key='{idem_key}';")
    lines.append(f"[3] Analyst read_erp=200; create_credit_request idempotent: id={s1['request_id']}, replay={s2['idempotent_replay']}, db_rows={cnt}")

    # 4. A2A Research Agent: public agent-card + bearer A2A_TOKEN task execution
    cc, tc = http_req(f"{u_a2a}/.well-known/agent-card.json")
    assert cc == 200 and "policy-research" in tc
    c_unauth, _ = http_req(f"{u_a2a}/", "POST", {}, {"jsonrpc": "2.0", "id": 1, "method": "tasks/send", "params": {"question": "test"}})
    assert c_unauth == 401, f"Expected 401 without A2A_TOKEN, got {c_unauth}"
    c_a2a, t_a2a = http_req(
        f"{u_a2a}/",
        "POST",
        {"Authorization": f"Bearer {env['A2A_TOKEN']}"},
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tasks/send",
            "params": {"message": {"role": "user", "parts": [{"type": "text", "text": "Trần hạn mức tín dụng theo phân khúc là bao nhiêu?"}]}},
        },
        timeout=60.0,
    )
    assert c_a2a == 200, f"A2A call failed: {c_a2a} {t_a2a}"
    a2a_res = json.loads(t_a2a)["result"]
    assert a2a_res["status"]["state"] == "completed", f"A2A not completed: {a2a_res}"
    ans = a2a_res["artifacts"][0]["parts"][0]["text"]
    srcs = a2a_res["artifacts"][1]["parts"][0]["data"]
    assert "DOC-CREDIT-02" in srcs or "DOC-CREDIT-02" in ans, f"Expected DOC-CREDIT-02 in A2A output: {srcs} / {ans}"
    lines.append(f"[4] A2A Research Agent: card=200(public), unauth=401, task=completed, sources={srcs}, answer={ans[:140]!r}...")

    lines.append("=== CP4 PASSED ===")
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
