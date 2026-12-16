"""Airflow DAG: CDC -> Bronze -> Silver -> Contract -> Gold -> Publish (every 1 minute)."""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]


def call_step(step: str, **context) -> dict:
    run_id = context["run_id"]
    url = f"{PIPELINE_URL}/steps/{step}"
    payload = json.dumps({"airflow_run_id": run_id}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {PIPELINE_TOKEN}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 422:
            # Data contract violation: fail immediately WITHOUT retry
            raise AirflowFailException(f"Data contract failed (HTTP 422): {body}")
        raise RuntimeError(f"Step {step} failed: HTTP {exc.code} {body}")


def run_bronze(**context) -> bool:
    res = call_step("bronze", **context)
    return bool(res.get("changed", False))


with DAG(
    dag_id="cdc_lakehouse_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "vin-day28",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
    },
    tags=["day28", "cdc", "lakehouse"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=run_bronze,
    )
    t_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=lambda **ctx: call_step("silver", **ctx),
    )
    t_contract = PythonOperator(
        task_id="contract_check",
        python_callable=lambda **ctx: call_step("contract", **ctx),
        retries=0,
    )
    t_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=lambda **ctx: call_step("gold", **ctx),
    )
    t_publish = PythonOperator(
        task_id="publish",
        python_callable=lambda **ctx: call_step("publish", **ctx),
    )

    t_bronze >> t_silver >> t_contract >> t_gold >> t_publish
