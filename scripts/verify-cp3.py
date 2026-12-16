#!/usr/bin/env python3
"""Tu kiem CP3 · Lakehouse + Airflow + Qdrant docs theo guides/PHASES.md -> evidence/cp3-lakehouse.txt."""

from __future__ import annotations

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
EVIDENCE_FILE = ROOT / "evidence" / "cp3-lakehouse.txt"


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
    timeout: float = 120.0,
) -> tuple[int, str]:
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


def psql(sql: str) -> str:
    proc = subprocess.run(
        ["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", sql],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def run_pipeline_full(base: str, hdrs: dict[str, str], run_id: str) -> tuple[int, dict]:
    for step in ("bronze", "silver"):
        c, t = http_req(f"{base}/steps/{step}", "POST", hdrs, {"airflow_run_id": run_id})
        if c != 200:
            return c, {"step": step, "body": t}
    c, t = http_req(f"{base}/steps/contract", "POST", hdrs, {"airflow_run_id": run_id})
    if c != 200:
        return c, json.loads(t)
    for step in ("gold", "publish"):
        c, t = http_req(f"{base}/steps/{step}", "POST", hdrs, {"airflow_run_id": run_id})
        if c != 200:
            return c, {"step": step, "body": t}
    return 200, json.loads(t)


def main() -> int:
    env = load_env(ENV_FILE)
    base = f"http://127.0.0.1:{env.get('PORT_PIPELINE', '28116')}"
    hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    qdrant_url = f"http://127.0.0.1:{env.get('PORT_QDRANT', '28107')}"
    q_hdrs = {"api-key": env["QDRANT_API_KEY"]}
    litellm_url = f"http://127.0.0.1:{env.get('PORT_LITELLM', '28108')}"
    l_hdrs = {"Authorization": f"Bearer {env['LITELLM_AGENT_KEY']}"}

    lines = [f"=== CP3 LAKEHOUSE + AIRFLOW + QDRANT VERIFICATION ({datetime.now(timezone.utc).isoformat()}) ==="]

    # 0. Initial full run (CDC + Docs)
    c, res = run_pipeline_full(base, hdrs, "cp3-init")
    assert c == 200, f"Initial pipeline failed: {c} {res}"
    v0 = int(res["gold_version"])
    lines.append(f"[0] Initial CDC publish OK: gold_version={v0}, row_count={res['row_count']}")

    for dstep in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
        dc, dt = http_req(f"{base}/steps/{dstep}", "POST", hdrs, {"airflow_run_id": "cp3-docs-init"})
        assert dc == 200, f"{dstep} failed: {dc} {dt}"
    lines.append("[0b] Docs pipeline (bronze->silver->contract->embed) OK")

    # 1. Source update -> gold_version increments & GET /facts/C-1001 updates
    c1, f1_raw = http_req(f"{base}/facts/C-1001", "GET", hdrs)
    assert c1 == 200, f"GET /facts/C-1001 failed: {c1} {f1_raw}"
    orig_credit = int(json.loads(f1_raw)["credit_vnd"])
    new_credit = orig_credit + 2_000_000
    psql(f"UPDATE crm.accounts SET credit_vnd={new_credit}, updated_at=NOW() WHERE id='C-1001';")
    time.sleep(3)
    c, res = run_pipeline_full(base, hdrs, "cp3-update-test")
    assert c == 200, f"Update pipeline failed: {c} {res}"
    v1 = int(res["gold_version"])
    assert v1 > v0, f"gold_version did not increase: {v0} -> {v1}"
    _, f1_new_raw = http_req(f"{base}/facts/C-1001", "GET", hdrs)
    assert int(json.loads(f1_new_raw)["credit_vnd"]) == new_credit
    # Restore original credit
    psql(f"UPDATE crm.accounts SET credit_vnd={orig_credit}, updated_at=NOW() WHERE id='C-1001';")
    time.sleep(2)
    c, res = run_pipeline_full(base, hdrs, "cp3-update-restore")
    assert c == 200
    v_after_restore = int(res["gold_version"])
    lines.append(f"[1] Source update -> Gold version incremented {v0} -> {v1} -> {v_after_restore}, /facts/C-1001 matched {new_credit}")

    # 2. Contract violation (SME credit > 400M) -> HTTP 422, Gold UNCHANGED, restore -> publishes
    sme_id = psql("SELECT id FROM crm.accounts WHERE segment='sme' ORDER BY id LIMIT 1;")
    sme_orig = int(psql(f"SELECT credit_vnd FROM crm.accounts WHERE id='{sme_id}';"))
    psql(f"UPDATE crm.accounts SET credit_vnd=999000000, updated_at=NOW() WHERE id='{sme_id}';")
    time.sleep(3)
    c_bad, bad_res = run_pipeline_full(base, hdrs, "cp3-contract-fail")
    assert c_bad == 422, f"Expected 422 on segment cap violation, got {c_bad} {bad_res}"
    _, pub_raw = http_req(f"{base}/publication", "GET", hdrs)
    assert int(json.loads(pub_raw)["gold_version"]) == v_after_restore, "Gold version changed despite contract failure!"
    # Restore SME credit
    psql(f"UPDATE crm.accounts SET credit_vnd={sme_orig}, updated_at=NOW() WHERE id='{sme_id}';")
    time.sleep(3)
    c_fix, fix_res = run_pipeline_full(base, hdrs, "cp3-contract-fix")
    assert c_fix == 200 and int(fix_res["gold_version"]) > v_after_restore
    v_after_fix = int(fix_res["gold_version"])
    lines.append(f"[2] Contract violation ({sme_id} credit=999M): HTTP 422 + quarantine, Gold stayed v{v_after_restore}; after restore -> v{v_after_fix}")

    # 3. Delete propagation: insert C-9999 -> publish -> delete C-9999 -> publish -> 404 in Gold
    psql("INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd) VALUES ('C-9999', 'Công ty Test Xóa', 'Hà Nội', 'sme', 'active', 100000000) ON CONFLICT (id) DO NOTHING;")
    time.sleep(3)
    c_ins, _ = run_pipeline_full(base, hdrs, "cp3-del-insert")
    assert c_ins == 200
    c_chk1, _ = http_req(f"{base}/facts/C-9999", "GET", hdrs)
    assert c_chk1 == 200, f"Inserted C-9999 missing in Gold: {c_chk1}"
    psql("DELETE FROM crm.accounts WHERE id='C-9999';")
    time.sleep(3)
    c_del, _ = run_pipeline_full(base, hdrs, "cp3-del-remove")
    assert c_del == 200
    c_chk2, _ = http_req(f"{base}/facts/C-9999", "GET", hdrs)
    assert c_chk2 == 404, f"Deleted C-9999 still present in Gold: {c_chk2}"
    lines.append("[3] Delete propagation verified: C-9999 inserted -> Gold 200 -> deleted -> Gold 404")

    # 4. Replay idempotency: bronze twice -> row count unchanged
    _, t_before = http_req(f"{base}/tables", "GET", hdrs)
    rows_before = json.loads(t_before)["bronze/cdc"]["rows"]
    cb1, tb1 = http_req(f"{base}/steps/bronze", "POST", hdrs, {"airflow_run_id": "cp3-replay-1"})
    cb2, tb2 = http_req(f"{base}/steps/bronze", "POST", hdrs, {"airflow_run_id": "cp3-replay-2"})
    assert cb1 == 200 and cb2 == 200
    assert json.loads(tb2)["changed"] is False
    _, t_after = http_req(f"{base}/tables", "GET", hdrs)
    rows_after = json.loads(t_after)["bronze/cdc"]["rows"]
    assert rows_before == rows_after, f"Bronze duplicated on replay: {rows_before} -> {rows_after}"
    lines.append(f"[4] Bronze replay idempotent: rows={rows_after}, changed=False")

    # 5. Semantic search in Qdrant + role filtering
    ce, te = http_req(
        f"{litellm_url}/v1/embeddings",
        "POST",
        l_hdrs,
        {"model": "embed", "input": ["Ai được phê duyệt hạn mức tín dụng?"]},
    )
    assert ce == 200
    qvec = json.loads(te)["data"][0]["embedding"]
    cq, tq = http_req(
        f"{qdrant_url}/collections/docs/points/search",
        "POST",
        q_hdrs,
        {
            "vector": qvec,
            "limit": 3,
            "with_payload": True,
            "filter": {"must": [{"key": "min_role", "match": {"any": ["viewer"]}}]},
        },
    )
    assert cq == 200, f"Qdrant search failed: {cq} {tq}"
    hits = json.loads(tq)["result"]
    hit_ids = [h["payload"]["doc_id"] for h in hits]
    assert any(d.startswith("DOC-CREDIT-") for d in hit_ids), f"Expected credit doc in top 3, got {hit_ids}"
    assert all(h["payload"]["min_role"] == "viewer" for h in hits), "Role filter leaked non-viewer doc!"
    lines.append(f"[5] Qdrant semantic search ('Ai được phê duyệt hạn mức tín dụng?', role=viewer): top3={hit_ids}")

    # 6. Airflow health + lineage events
    ca, _ = http_req(f"http://127.0.0.1:{env.get('PORT_AIRFLOW', '28102')}/health")
    assert ca == 200, f"Airflow webserver unhealthy: {ca}"
    cl, tl = http_req(f"{base}/lineage/events?limit=5", "GET", hdrs)
    assert cl == 200 and json.loads(tl)["count"] >= 5
    lines.append(f"[6] Airflow webserver HTTP {ca}, OpenLineage events available (count>={json.loads(tl)['count']})")

    lines.append("=== CP3 PASSED ===")
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
