#!/usr/bin/env python3
"""One-shot Debezium CDC connector registration (idempotent, verifies RUNNING state)."""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

CONNECT_URL = os.environ.get("CONNECT_URL", "http://connect:8083").rstrip("/")
CONNECTOR_NAME = "vin-day28-postgres-cdc"
CDC_PASSWORD = os.environ["CDC_PASSWORD"]


def http_req(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, str]:
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if raw is not None else {}
    req = urllib.request.Request(url, data=raw, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def wait_for_connect(timeout_s: int = 120) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            code, _ = http_req(f"{CONNECT_URL}/connectors")
            if code == 200:
                return
        except OSError:
            pass
        time.sleep(3)
    raise RuntimeError("Debezium Connect did not become ready in time")


def main() -> int:
    wait_for_connect()
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "cdc",
        "database.password": CDC_PASSWORD,
        "database.dbname": "capstone",
        "topic.prefix": "vin",
        "plugin.name": "pgoutput",
        "slot.name": "day28_slot",
        "publication.name": "day28_publication",
        "publication.autocreate.mode": "disabled",
        "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
        "snapshot.mode": "initial",
        "tombstones.on.delete": "true",
        "decimal.handling.mode": "string",
        "time.precision.mode": "connect",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }

    code, text = http_req(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/config", method="PUT", body=config)
    if code not in (200, 201):
        print(f"[register-cdc] Failed PUT connector: HTTP {code} {text}", file=sys.stderr)
        return 1
    print(f"[register-cdc] Registered connector '{CONNECTOR_NAME}' (HTTP {code})")

    # Wait until connector and task 0 are RUNNING
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        sc, body = http_req(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
        if sc == 200:
            data = json.loads(body)
            c_state = data.get("connector", {}).get("state")
            tasks = data.get("tasks", [])
            t_states = [t.get("state") for t in tasks]
            if c_state == "RUNNING" and tasks and all(s == "RUNNING" for s in t_states):
                print(f"[register-cdc] Connector RUNNING, tasks={t_states}")
                return 0
            if any(s == "FAILED" for s in t_states) or c_state == "FAILED":
                print(f"[register-cdc] Connector FAILED: {body}", file=sys.stderr)
                return 1
        time.sleep(2)

    print("[register-cdc] Timed out waiting for RUNNING state", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
