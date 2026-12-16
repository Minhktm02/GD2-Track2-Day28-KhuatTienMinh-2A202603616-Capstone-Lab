#!/usr/bin/env python3
"""Tu kiem CP2 · Du lieu va CDC theo guides/PHASES.md va ghi evidence/cp2-cdc.txt."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_FILE = ROOT / "evidence" / "cp2-cdc.txt"


def run_cmd(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return proc.stdout.strip()


def psql(sql: str) -> str:
    return run_cmd(
        ["docker", "compose", "-p", "vin-day28", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", sql]
    )


def main() -> int:
    lines: list[str] = [
        f"=== CP2 DATA & CDC VERIFICATION ({datetime.now(timezone.utc).isoformat()}) ===",
    ]

    # 1. Deterministic generator check (2 runs -> identical SHA256)
    with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
        o1 = run_cmd([sys.executable, str(ROOT / "services" / "datagen" / "generate.py"), "--seed", "282026", "--out-dir", d1])
        o2 = run_cmd([sys.executable, str(ROOT / "services" / "datagen" / "generate.py"), "--seed", "282026", "--out-dir", d2])
        h1 = o1.split("sha256=")[-1].strip()
        h2 = o2.split("sha256=")[-1].strip()
        assert h1 == h2 and len(h1) == 64, f"Non-deterministic datagen: {h1} vs {h2}"
        lines.append(f"[1] Deterministic datagen: 2 runs identical sha256={h1}")

    # 2. Postgres row counts
    c_acc = int(psql("SELECT count(*) FROM crm.accounts;"))
    c_ord = int(psql("SELECT count(*) FROM erp.orders;"))
    c_req = int(psql("SELECT count(*) FROM erp.credit_requests;"))
    assert c_acc >= 200 and c_ord >= 2000 and c_req >= 300, f"Low counts: {c_acc}/{c_ord}/{c_req}"
    lines.append(f"[2] Postgres counts: accounts={c_acc}, orders={c_ord}, credit_requests={c_req}")

    # 3. Debezium connector RUNNING
    status_raw = urllib.request.urlopen("http://127.0.0.1:28115/connectors/vin-day28-postgres-cdc/status", timeout=10).read().decode()
    status_json = json.loads(status_raw)
    c_state = status_json["connector"]["state"]
    t_states = [t["state"] for t in status_json["tasks"]]
    assert c_state == "RUNNING" and t_states == ["RUNNING"], f"Debezium not RUNNING: {status_json}"
    lines.append(f"[3] Debezium connector: state={c_state}, tasks={t_states}")

    # 4. Kafka topics exist (vin.crm.accounts, vin.erp.orders, vin.erp.credit_requests)
    topics_out = run_cmd([
        "docker", "compose", "-p", "vin-day28", "exec", "-T", "kafka",
        "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list"
    ])
    topics = set(topics_out.splitlines())
    expected = {"vin.crm.accounts", "vin.erp.orders", "vin.erp.credit_requests"}
    assert expected.issubset(topics), f"Missing Kafka topics: {expected - topics}"
    lines.append(f"[4] Kafka topics verified: {sorted(expected)}")

    # 5. Live CDC test: update C-1001 credit_vnd +1,000,000 then restore, verify CDC update event in topic
    orig_credit = int(psql("SELECT credit_vnd FROM crm.accounts WHERE id='C-1001';"))
    new_credit = orig_credit + 1_000_000
    psql(f"UPDATE crm.accounts SET credit_vnd={new_credit}, updated_at=NOW() WHERE id='C-1001';")
    time.sleep(3)
    # Restore original credit_vnd so seed state stays clean
    psql(f"UPDATE crm.accounts SET credit_vnd={orig_credit}, updated_at=NOW() WHERE id='C-1001';")
    time.sleep(2)

    tail_msgs = run_cmd([
        "docker", "compose", "-p", "vin-day28", "exec", "-T", "kafka",
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", "localhost:9092",
        "--topic", "vin.crm.accounts",
        "--from-beginning",
        "--timeout-ms", "6000",
    ])
    assert str(new_credit) in tail_msgs, f"Updated credit_vnd={new_credit} not found in vin.crm.accounts"
    msg_count = len([ln for ln in tail_msgs.splitlines() if ln.strip()])
    lines.append(f"[5] Live CDC update verified on vin.crm.accounts: {orig_credit} -> {new_credit} -> {orig_credit} (total msgs={msg_count})")

    lines.append("=== CP2 PASSED ===")
    EVIDENCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
