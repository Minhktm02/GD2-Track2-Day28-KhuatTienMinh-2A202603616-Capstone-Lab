"""Lakehouse + Qdrant Pipeline Service (Bronze -> Silver -> Contract -> Gold -> Publish + Docs)."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from kafka import KafkaConsumer, TopicPartition
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel

# === Config ===
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000").rstrip("/")
S3_ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
S3_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
LAKE_BUCKET = os.environ.get("MINIO_BUCKET_LAKE", "lake")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
PG_DSN = os.environ["INGEST_PG_DSN"]
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_API_KEY = os.environ["LITELLM_AGENT_KEY"]
DOCS_JSON_PATH = Path(os.environ.get("DOCS_JSON_PATH", "/data/generated/documents.json"))
CONTRACTS_DIR = Path(os.environ.get("CONTRACTS_DIR", "/contracts"))

STORAGE_OPTIONS = {
    "AWS_ACCESS_KEY_ID": S3_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": S3_SECRET_KEY,
    "AWS_ENDPOINT_URL": S3_ENDPOINT,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    "AWS_EC2_METADATA_DISABLED": "true",
}

TOPICS = {
    "accounts": ("vin.crm.accounts", re.compile(r"^C-[0-9]+$")),
    "orders": ("vin.erp.orders", re.compile(r"^O-[0-9]+$")),
    "credit_requests": ("vin.erp.credit_requests", re.compile(r"^R-[0-9]+$")),
}

# === Prometheus Metrics ===
STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions",
    ["step", "outcome"],
)
GOLD_VERSION_GAUGE = Gauge("day28_pipeline_gold_version", "Published Gold Delta version")
PUBLISHED_SECONDS_GAUGE = Gauge("day28_pipeline_published_seconds", "Unix timestamp of last Gold publish")
CDC_DELAY_GAUGE = Gauge("day28_pipeline_cdc_delay_seconds", "Estimated CDC end-to-end delay in seconds")

app = FastAPI(title="vin-day28-pipeline")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name="us-east-1",
    )


def s3_put_json(key: str, data: Any) -> None:
    body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    s3_client().put_object(Bucket=LAKE_BUCKET, Key=key, Body=body, ContentType="application/json")


def s3_get_json(key: str) -> Any | None:
    try:
        obj = s3_client().get_object(Bucket=LAKE_BUCKET, Key=key)
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:
        return None


def delta_uri(rel_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{rel_path.lstrip('/')}"


def read_delta_or_none(rel_path: str, version: int | None = None) -> tuple[pa.Table | None, int | None]:
    uri = delta_uri(rel_path)
    try:
        dt = DeltaTable(uri, version=version, storage_options=STORAGE_OPTIONS)
        return dt.to_pyarrow_table(), dt.version()
    except Exception:
        return None, None


def emit_lineage(step: str, run_id: str, event_type: str, row_count: int | None = None, extra: dict | None = None) -> None:
    now = datetime.now(timezone.utc)
    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "run": {"runId": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{run_id}:{step}"))},
        "job": {"namespace": "vin-day28", "name": f"pipeline.{step}"},
        "outputs": [
            {
                "namespace": f"s3://{LAKE_BUCKET}",
                "name": step,
                "facets": {
                    "outputStatistics": {"rowCount": row_count} if row_count is not None else {},
                    "extra": extra or {},
                },
            }
        ],
    }
    key = f"lineage/{now.strftime('%Y%m%d')}/{now.strftime('%H%M%S%f')}-{step}-{event_type.lower()}.json"
    s3_put_json(key, event)


def require_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid pipeline token")


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# =============================================================================
# CDC LAKEHOUSE STEPS
# =============================================================================
@app.post("/steps/bronze", dependencies=[Depends(require_token)])
def step_bronze(req: StepRequest) -> dict[str, Any]:
    emit_lineage("bronze", req.airflow_run_id, "START")
    try:
        existing_tbl, _ = read_delta_or_none("bronze/cdc")
        max_offsets: dict[str, int] = {}
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            con = duckdb.connect()
            con.register("b", existing_tbl)
            for topic, max_off in con.execute("SELECT topic, MAX(offset_id) FROM b GROUP BY topic").fetchall():
                max_offsets[str(topic)] = int(max_off)
            con.close()

        consumer = KafkaConsumer(
            bootstrap_servers=[KAFKA_BOOTSTRAP],
            enable_auto_commit=False,
            consumer_timeout_ms=2000,
            max_poll_records=2000,
        )
        topic_regex = {t: rx for _, (t, rx) in TOPICS.items()}
        tps = [TopicPartition(t, 0) for t in topic_regex.keys()]
        consumer.assign(tps)
        for tp in tps:
            start_off = max_offsets.get(tp.topic, -1) + 1
            consumer.seek(tp, start_off)

        rows: list[dict[str, Any]] = []
        bad_records: list[dict[str, Any]] = []

        # Poll until no more records arrive
        empty_polls = 0
        while len(rows) < 10000 and empty_polls < 2:
            polled = consumer.poll(timeout_ms=1500, max_records=2000)
            if not polled:
                empty_polls += 1
                continue
            empty_polls = 0
            for tp, records in polled.items():
                rx = topic_regex[tp.topic]
                for rec in records:
                    key_id = ""
                    if rec.key:
                        try:
                            key_obj = json.loads(rec.key.decode("utf-8"))
                            key_id = str(key_obj.get("id", ""))
                        except Exception:
                            key_id = ""

                    if rec.value is None:
                        # Tombstone event after DELETE
                        rows.append(
                            {
                                "topic": tp.topic,
                                "offset_id": int(rec.offset),
                                "key_id": key_id,
                                "op": "tombstone",
                                "after_json": "",
                                "source_ms": int(rec.timestamp or int(time.time() * 1000)),
                            }
                        )
                        continue

                    try:
                        val_obj = json.loads(rec.value.decode("utf-8"))
                        op = str(val_obj.get("op", ""))
                        after = val_obj.get("after")
                        before = val_obj.get("before")
                        if not key_id:
                            if isinstance(after, dict) and "id" in after:
                                key_id = str(after["id"])
                            elif isinstance(before, dict) and "id" in before:
                                key_id = str(before["id"])
                        source_ms = int((val_obj.get("source") or {}).get("ts_ms") or val_obj.get("ts_ms") or int(time.time() * 1000))
                        if op not in ("c", "r", "u", "d") or not rx.match(key_id):
                            raise ValueError(f"invalid op={op!r} or key_id={key_id!r}")
                        rows.append(
                            {
                                "topic": tp.topic,
                                "offset_id": int(rec.offset),
                                "key_id": key_id,
                                "op": op,
                                "after_json": json.dumps(after, ensure_ascii=False) if after is not None else "",
                                "source_ms": source_ms,
                            }
                        )
                    except Exception as exc:
                        bad_records.append(
                            {
                                "topic": tp.topic,
                                "offset_id": int(rec.offset),
                                "error": str(exc),
                            }
                        )
        consumer.close()

        if bad_records:
            ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
            s3_put_json(f"quarantine/bronze-{ts}.json", {"run_id": req.airflow_run_id, "bad_records": bad_records})
            STEPS_TOTAL.labels(step="bronze", outcome="contract_failure").inc()

        if not rows:
            STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
            emit_lineage("bronze", req.airflow_run_id, "COMPLETE", row_count=0)
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("topic", pa.string()),
                ("offset_id", pa.int64()),
                ("key_id", pa.string()),
                ("op", pa.string()),
                ("after_json", pa.string()),
                ("source_ms", pa.int64()),
            ]
        )
        pa_tbl = pa.Table.from_pylist(rows, schema=schema)
        write_deltalake(
            delta_uri("bronze/cdc"),
            pa_tbl,
            mode="append",
            storage_options=STORAGE_OPTIONS,
        )
        STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
        emit_lineage("bronze", req.airflow_run_id, "COMPLETE", row_count=len(rows))
        return {"changed": True, "rows": len(rows)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="bronze", outcome="error").inc()
        emit_lineage("bronze", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/silver", dependencies=[Depends(require_token)])
def step_silver(req: StepRequest) -> dict[str, Any]:
    emit_lineage("silver", req.airflow_run_id, "START")
    try:
        bronze_tbl, _ = read_delta_or_none("bronze/cdc")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
            emit_lineage("silver", req.airflow_run_id, "COMPLETE", row_count=0)
            return {"changed": False, "counts": {}}

        con = duckdb.connect()
        con.register("bronze_cdc", bronze_tbl)
        counts: dict[str, int] = {}

        for name, (topic, _) in TOPICS.items():
            latest = con.execute(
                """
                WITH ranked AS (
                    SELECT key_id, op, after_json, offset_id,
                           ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ? AND op <> 'tombstone'
                )
                SELECT after_json FROM ranked WHERE rn = 1 AND op <> 'd' AND after_json <> ''
                """,
                [topic],
            ).fetchall()

            parsed = [json.loads(r[0]) for r in latest]
            if name == "accounts":
                schema = pa.schema(
                    [
                        ("id", pa.string()),
                        ("display_name", pa.string()),
                        ("region", pa.string()),
                        ("segment", pa.string()),
                        ("status", pa.string()),
                        ("credit_vnd", pa.int64()),
                        ("updated_at", pa.string()),
                    ]
                )
                typed = [
                    {
                        "id": str(d["id"]),
                        "display_name": str(d.get("display_name", "")),
                        "region": str(d.get("region", "")),
                        "segment": str(d.get("segment", "")),
                        "status": str(d.get("status", "")),
                        "credit_vnd": int(d.get("credit_vnd", 0)),
                        "updated_at": str(d.get("updated_at", "")),
                    }
                    for d in parsed
                ]
            elif name == "orders":
                schema = pa.schema(
                    [
                        ("id", pa.string()),
                        ("account_id", pa.string()),
                        ("amount_vnd", pa.int64()),
                        ("status", pa.string()),
                        ("updated_at", pa.string()),
                    ]
                )
                typed = [
                    {
                        "id": str(d["id"]),
                        "account_id": str(d.get("account_id", "")),
                        "amount_vnd": int(d.get("amount_vnd", 0)),
                        "status": str(d.get("status", "")),
                        "updated_at": str(d.get("updated_at", "")),
                    }
                    for d in parsed
                ]
            else:
                schema = pa.schema(
                    [
                        ("id", pa.string()),
                        ("account_id", pa.string()),
                        ("requested_vnd", pa.int64()),
                        ("reason", pa.string()),
                        ("status", pa.string()),
                        ("idempotency_key", pa.string()),
                        ("updated_at", pa.string()),
                    ]
                )
                typed = [
                    {
                        "id": str(d["id"]),
                        "account_id": str(d.get("account_id", "")),
                        "requested_vnd": int(d.get("requested_vnd", 0)),
                        "reason": str(d.get("reason", "")),
                        "status": str(d.get("status", "")),
                        "idempotency_key": str(d.get("idempotency_key", "")),
                        "updated_at": str(d.get("updated_at", "")),
                    }
                    for d in parsed
                ]

            pa_tbl = pa.Table.from_pylist(typed, schema=schema)
            write_deltalake(
                delta_uri(f"silver/{name}"),
                pa_tbl,
                mode="overwrite",
                storage_options=STORAGE_OPTIONS,
            )
            counts[name] = len(typed)

        con.close()
        STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
        emit_lineage("silver", req.airflow_run_id, "COMPLETE", row_count=sum(counts.values()), extra=counts)
        return {"changed": True, "counts": counts}
    except Exception as exc:
        STEPS_TOTAL.labels(step="silver", outcome="error").inc()
        emit_lineage("silver", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/contract", dependencies=[Depends(require_token)])
def step_contract(req: StepRequest) -> dict[str, Any]:
    emit_lineage("contract", req.airflow_run_id, "START")
    spec = yaml.safe_load((CONTRACTS_DIR / "silver_contracts.yaml").read_text(encoding="utf-8"))
    checks = spec["checks"]

    con = duckdb.connect()
    for name in ("accounts", "orders", "credit_requests"):
        tbl, _ = read_delta_or_none(f"silver/{name}")
        if tbl is None:
            con.close()
            raise HTTPException(status_code=422, detail={"message": f"Missing silver/{name}", "failed": [name]})
        con.register(f"silver_{name}", tbl)

    results = []
    failed = []
    for chk in checks:
        violations = int(con.execute(chk["sql"]).fetchone()[0])
        entry = {"name": chk["name"], "dataset": chk["dataset"], "violations": violations}
        results.append(entry)
        if violations > 0:
            failed.append(entry)
    con.close()

    ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    report = {
        "run_id": req.airflow_run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "ok": len(failed) == 0,
        "total_checks": len(checks),
        "failed": failed,
        "results": results,
    }
    s3_put_json(f"contracts/silver-{ts}.json", report)

    if failed:
        s3_put_json(f"quarantine/silver-{ts}.json", report)
        STEPS_TOTAL.labels(step="contract", outcome="error").inc()
        emit_lineage("contract", req.airflow_run_id, "FAIL", extra={"failed": failed})
        raise HTTPException(
            status_code=422,
            detail={"message": "Silver data contract violated", "failed": failed},
        )

    STEPS_TOTAL.labels(step="contract", outcome="ok").inc()
    emit_lineage("contract", req.airflow_run_id, "COMPLETE", row_count=len(checks))
    return {"ok": True, "checks": len(checks), "changed": True}


@app.post("/steps/gold", dependencies=[Depends(require_token)])
def step_gold(req: StepRequest) -> dict[str, Any]:
    emit_lineage("gold", req.airflow_run_id, "START")
    try:
        con = duckdb.connect()
        for name in ("accounts", "orders", "credit_requests"):
            tbl, _ = read_delta_or_none(f"silver/{name}")
            if tbl is None:
                raise RuntimeError(f"Missing silver/{name}")
            con.register(f"silver_{name}", tbl)

        facts_pa = con.execute(
            """
            WITH ord_agg AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid'))::INT AS confirmed_order_count,
                       COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0)::BIGINT AS confirmed_total_vnd
                FROM silver_orders
                GROUP BY account_id
            ),
            req_agg AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status = 'submitted')::INT AS open_credit_requests
                FROM silver_credit_requests
                GROUP BY account_id
            )
            SELECT
                a.id AS account_id,
                a.display_name,
                a.region,
                a.segment,
                a.status,
                a.credit_vnd::BIGINT AS credit_vnd,
                COALESCE(o.confirmed_order_count, 0)::INT AS confirmed_order_count,
                COALESCE(o.confirmed_total_vnd, 0)::BIGINT AS confirmed_total_vnd,
                COALESCE(r.open_credit_requests, 0)::INT AS open_credit_requests
            FROM silver_accounts a
            LEFT JOIN ord_agg o ON a.id = o.account_id
            LEFT JOIN req_agg r ON a.id = r.account_id
            ORDER BY a.id
            """
        ).to_arrow_table()

        con.register("gold_facts_tmp", facts_pa)
        region_pa = con.execute(
            """
            SELECT
                region,
                COUNT(*)::INT AS account_count,
                SUM(credit_vnd)::BIGINT AS total_credit_vnd,
                SUM(confirmed_order_count)::INT AS confirmed_order_count,
                SUM(confirmed_total_vnd)::BIGINT AS confirmed_total_vnd,
                SUM(open_credit_requests)::INT AS open_credit_requests
            FROM gold_facts_tmp
            GROUP BY region
            ORDER BY region
            """
        ).to_arrow_table()
        con.close()

        write_deltalake(
            delta_uri("gold/account_facts"),
            facts_pa,
            mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        write_deltalake(
            delta_uri("gold/region_summary"),
            region_pa,
            mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )

        _, gold_ver = read_delta_or_none("gold/account_facts")
        STEPS_TOTAL.labels(step="gold", outcome="ok").inc()
        emit_lineage(
            "gold",
            req.airflow_run_id,
            "COMPLETE",
            row_count=facts_pa.num_rows,
            extra={"gold_version": gold_ver, "regions": region_pa.num_rows},
        )
        return {"changed": True, "gold_version": gold_ver, "account_facts_rows": facts_pa.num_rows, "region_rows": region_pa.num_rows}
    except Exception as exc:
        STEPS_TOTAL.labels(step="gold", outcome="error").inc()
        emit_lineage("gold", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/publish", dependencies=[Depends(require_token)])
def step_publish(req: StepRequest) -> dict[str, Any]:
    emit_lineage("publish", req.airflow_run_id, "START")
    try:
        facts_tbl, gold_ver = read_delta_or_none("gold/account_facts")
        if facts_tbl is None or gold_ver is None:
            raise RuntimeError("gold/account_facts not found")

        bronze_tbl, _ = read_delta_or_none("bronze/cdc")
        cdc_delay = 0.0
        if bronze_tbl is not None and bronze_tbl.num_rows > 0:
            con = duckdb.connect()
            con.register("b", bronze_tbl)
            max_ms = con.execute("SELECT MAX(source_ms) FROM b").fetchone()[0]
            con.close()
            if max_ms:
                cdc_delay = max(0.0, time.time() - (float(max_ms) / 1000.0))

        now_ts = time.time()
        published_at = datetime.fromtimestamp(now_ts, tz=timezone.utc).isoformat()
        rows = facts_tbl.to_pylist()

        with psycopg.connect(PG_DSN) as pg:
            with pg.cursor() as cur:
                cur.execute("DELETE FROM serving.account_features")
                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status, credit_vnd,
                        confirmed_order_count, confirmed_total_vnd, open_credit_requests,
                        gold_version, published_at
                    ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """,
                    [
                        (
                            r["account_id"],
                            r["display_name"],
                            r["region"],
                            r["segment"],
                            r["status"],
                            int(r["credit_vnd"]),
                            int(r["confirmed_order_count"]),
                            int(r["confirmed_total_vnd"]),
                            int(r["open_credit_requests"]),
                            int(gold_ver),
                            published_at,
                        )
                        for r in rows
                    ],
                )
            pg.commit()

        manifest = {
            "gold_version": int(gold_ver),
            "published_at": published_at,
            "published_epoch": now_ts,
            "cdc_delay_seconds": round(cdc_delay, 3),
            "row_count": len(rows),
        }
        s3_put_json("manifests/latest.json", manifest)

        GOLD_VERSION_GAUGE.set(int(gold_ver))
        PUBLISHED_SECONDS_GAUGE.set(now_ts)
        CDC_DELAY_GAUGE.set(round(cdc_delay, 3))
        STEPS_TOTAL.labels(step="publish", outcome="ok").inc()
        emit_lineage("publish", req.airflow_run_id, "COMPLETE", row_count=len(rows), extra=manifest)
        return {"changed": True, **manifest}
    except Exception as exc:
        STEPS_TOTAL.labels(step="publish", outcome="error").inc()
        emit_lineage("publish", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


# =============================================================================
# POLICY DOCUMENTS -> QDRANT STEPS
# =============================================================================
@app.post("/steps/docs_bronze", dependencies=[Depends(require_token)])
def step_docs_bronze(req: StepRequest) -> dict[str, Any]:
    emit_lineage("docs_bronze", req.airflow_run_id, "START")
    try:
        if not DOCS_JSON_PATH.exists():
            raise FileNotFoundError(f"Documents JSON not found at {DOCS_JSON_PATH}")
        docs = json.loads(DOCS_JSON_PATH.read_text(encoding="utf-8"))

        existing_tbl, _ = read_delta_or_none("bronze/documents")
        seen: set[tuple[str, str]] = set()
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            for r in existing_tbl.to_pylist():
                seen.add((str(r["id"]), str(r["revision"])))

        now_iso = datetime.now(timezone.utc).isoformat()
        new_rows = []
        for d in docs:
            canonical = json.dumps(d, ensure_ascii=False, sort_keys=True)
            rev = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
            if (str(d["id"]), rev) in seen:
                continue
            new_rows.append(
                {
                    "id": str(d["id"]),
                    "title": str(d["title"]),
                    "category": str(d["category"]),
                    "min_role": str(d["min_role"]),
                    "content": str(d["content"]),
                    "revision": rev,
                    "ingested_at": now_iso,
                }
            )

        if not new_rows:
            STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
            emit_lineage("docs_bronze", req.airflow_run_id, "COMPLETE", row_count=0)
            return {"changed": False, "rows": 0}

        schema = pa.schema(
            [
                ("id", pa.string()),
                ("title", pa.string()),
                ("category", pa.string()),
                ("min_role", pa.string()),
                ("content", pa.string()),
                ("revision", pa.string()),
                ("ingested_at", pa.string()),
            ]
        )
        write_deltalake(
            delta_uri("bronze/documents"),
            pa.Table.from_pylist(new_rows, schema=schema),
            mode="append",
            storage_options=STORAGE_OPTIONS,
        )
        STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
        emit_lineage("docs_bronze", req.airflow_run_id, "COMPLETE", row_count=len(new_rows))
        return {"changed": True, "rows": len(new_rows)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_bronze", outcome="error").inc()
        emit_lineage("docs_bronze", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/docs_silver", dependencies=[Depends(require_token)])
def step_docs_silver(req: StepRequest) -> dict[str, Any]:
    emit_lineage("docs_silver", req.airflow_run_id, "START")
    try:
        bronze_tbl, _ = read_delta_or_none("bronze/documents")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
            emit_lineage("docs_silver", req.airflow_run_id, "COMPLETE", row_count=0)
            return {"changed": False, "rows": 0}

        con = duckdb.connect()
        con.register("b_docs", bronze_tbl)
        silver_pa = con.execute(
            """
            WITH ranked AS (
                SELECT id, title, category, min_role, content, revision, ingested_at,
                       ROW_NUMBER() OVER (PARTITION BY id ORDER BY ingested_at DESC) AS rn
                FROM b_docs
            )
            SELECT id, title, category, min_role, content, revision
            FROM ranked WHERE rn = 1
            ORDER BY id
            """
        ).to_arrow_table()
        con.close()

        write_deltalake(
            delta_uri("silver/documents"),
            silver_pa,
            mode="overwrite",
            storage_options=STORAGE_OPTIONS,
        )
        STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
        emit_lineage("docs_silver", req.airflow_run_id, "COMPLETE", row_count=silver_pa.num_rows)
        return {"changed": True, "rows": silver_pa.num_rows}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_silver", outcome="error").inc()
        emit_lineage("docs_silver", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/docs_contract", dependencies=[Depends(require_token)])
def step_docs_contract(req: StepRequest) -> dict[str, Any]:
    emit_lineage("docs_contract", req.airflow_run_id, "START")
    spec = yaml.safe_load((CONTRACTS_DIR / "docs_contracts.yaml").read_text(encoding="utf-8"))
    tbl, _ = read_delta_or_none("silver/documents")
    if tbl is None:
        raise HTTPException(status_code=422, detail={"message": "Missing silver/documents", "failed": ["documents"]})

    con = duckdb.connect()
    con.register("silver_documents", tbl)
    failed = []
    for chk in spec["checks"]:
        v = int(con.execute(chk["sql"]).fetchone()[0])
        if v > 0:
            failed.append({"name": chk["name"], "violations": v})
    con.close()

    ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    report = {"run_id": req.airflow_run_id, "ok": len(failed) == 0, "failed": failed}
    s3_put_json(f"contracts/docs-{ts}.json", report)
    if failed:
        s3_put_json(f"quarantine/docs-{ts}.json", report)
        STEPS_TOTAL.labels(step="docs_contract", outcome="error").inc()
        emit_lineage("docs_contract", req.airflow_run_id, "FAIL", extra={"failed": failed})
        raise HTTPException(status_code=422, detail={"message": "Docs contract violated", "failed": failed})

    STEPS_TOTAL.labels(step="docs_contract", outcome="ok").inc()
    emit_lineage("docs_contract", req.airflow_run_id, "COMPLETE", row_count=len(spec["checks"]))
    return {"ok": True, "checks": len(spec["checks"]), "changed": True}


def doc_point_id(doc_id: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, f"vin-day28-doc:{doc_id}"))


@app.post("/steps/docs_embed", dependencies=[Depends(require_token)])
def step_docs_embed(req: StepRequest) -> dict[str, Any]:
    emit_lineage("docs_embed", req.airflow_run_id, "START")
    try:
        tbl, _ = read_delta_or_none("silver/documents")
        if tbl is None or tbl.num_rows == 0:
            raise RuntimeError("silver/documents is empty")
        docs = tbl.to_pylist()

        q_headers = {"api-key": QDRANT_API_KEY, "Content-Type": "application/json"}
        with httpx.Client(timeout=60.0) as client:
            # Ensure collection exists (384-dim Cosine)
            r = client.get(f"{QDRANT_URL}/collections/docs", headers=q_headers)
            if r.status_code == 404:
                cr = client.put(
                    f"{QDRANT_URL}/collections/docs",
                    headers=q_headers,
                    json={"vectors": {"size": 384, "distance": "Cosine"}},
                )
                cr.raise_for_status()
            for field in ("doc_id", "category", "min_role"):
                client.put(
                    f"{QDRANT_URL}/collections/docs/index",
                    headers=q_headers,
                    json={"field_name": field, "field_schema": "keyword"},
                )

            # Embed in batches of 16 via LiteLLM alias `embed`
            points = []
            valid_ids = set()
            batch_size = 16
            for start in range(0, len(docs), batch_size):
                batch = docs[start : start + batch_size]
                texts = [f"{d['title']}\n{d['content']}" for d in batch]
                er = client.post(
                    f"{LITELLM_URL}/v1/embeddings",
                    headers={"Authorization": f"Bearer {LITELLM_API_KEY}", "Content-Type": "application/json"},
                    json={"model": "embed", "input": texts},
                )
                er.raise_for_status()
                edata = er.json()["data"]
                for d, item in zip(batch, edata):
                    vec = item["embedding"]
                    if len(vec) != 384:
                        raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
                    pid = doc_point_id(d["id"])
                    valid_ids.add(pid)
                    points.append(
                        {
                            "id": pid,
                            "vector": vec,
                            "payload": {
                                "doc_id": d["id"],
                                "title": d["title"],
                                "category": d["category"],
                                "min_role": d["min_role"],
                                "content": d["content"],
                                "revision": d["revision"],
                            },
                        }
                    )

            ur = client.put(
                f"{QDRANT_URL}/collections/docs/points?wait=true",
                headers=q_headers,
                json={"points": points},
            )
            ur.raise_for_status()

            # Remove stale points not in Silver
            sr = client.post(
                f"{QDRANT_URL}/collections/docs/points/scroll",
                headers=q_headers,
                json={"limit": 1000, "with_payload": False, "with_vector": False},
            )
            if sr.status_code == 200:
                existing_ids = {str(p["id"]) for p in sr.json().get("result", {}).get("points", [])}
                stale = list(existing_ids - valid_ids)
                if stale:
                    client.post(
                        f"{QDRANT_URL}/collections/docs/points/delete?wait=true",
                        headers=q_headers,
                        json={"points": stale},
                    )

        STEPS_TOTAL.labels(step="docs_embed", outcome="ok").inc()
        emit_lineage("docs_embed", req.airflow_run_id, "COMPLETE", row_count=len(points))
        return {"changed": True, "embedded": len(points)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_embed", outcome="error").inc()
        emit_lineage("docs_embed", req.airflow_run_id, "FAIL", extra={"error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


# =============================================================================
# READ / SERVING APIs
# =============================================================================
@app.get("/publication", dependencies=[Depends(require_token)])
def get_publication() -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if manifest is None:
        return {"gold_version": None, "published_at": None, "row_count": 0}
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(require_token)])
def get_facts(account_id: str) -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if manifest is None or manifest.get("gold_version") is None:
        raise HTTPException(status_code=404, detail="No published Gold version yet")
    pub_ver = int(manifest["gold_version"])
    tbl, _ = read_delta_or_none("gold/account_facts", version=pub_ver)
    if tbl is None:
        raise HTTPException(status_code=404, detail="Published Gold table missing")
    con = duckdb.connect()
    con.register("gf", tbl)
    row = con.execute("SELECT * FROM gf WHERE account_id = ?", [account_id]).to_arrow_table().to_pylist()
    con.close()
    if not row:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold v{pub_ver}")
    out = row[0]
    out["gold_version"] = pub_ver
    return out


@app.get("/gold/region_summary", dependencies=[Depends(require_token)])
def get_region_summary() -> dict[str, Any]:
    manifest = s3_get_json("manifests/latest.json")
    if manifest is None or manifest.get("gold_version") is None:
        raise HTTPException(status_code=404, detail="No published Gold version yet")
    pub_ver = int(manifest["gold_version"])
    tbl, _ = read_delta_or_none("gold/region_summary", version=pub_ver)
    if tbl is None:
        tbl, _ = read_delta_or_none("gold/region_summary")
    rows = tbl.to_pylist() if tbl is not None else []
    return {"gold_version": pub_ver, "regions": rows}


@app.get("/tables", dependencies=[Depends(require_token)])
def get_tables() -> dict[str, Any]:
    names = [
        "bronze/cdc",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "gold/account_facts",
        "gold/region_summary",
        "bronze/documents",
        "silver/documents",
    ]
    out = {}
    for n in names:
        tbl, ver = read_delta_or_none(n)
        out[n] = {"version": ver, "rows": tbl.num_rows if tbl is not None else 0}
    return out


@app.get("/lineage/events", dependencies=[Depends(require_token)])
def get_lineage_events(limit: int = 20) -> dict[str, Any]:
    cli = s3_client()
    resp = cli.list_objects_v2(Bucket=LAKE_BUCKET, Prefix="lineage/")
    objs = sorted(resp.get("Contents", []), key=lambda o: o["Key"], reverse=True)[: max(1, min(limit, 100))]
    events = []
    for o in objs:
        data = s3_get_json(o["Key"])
        if data is not None:
            events.append(data)
    return {"count": len(events), "events": events}
