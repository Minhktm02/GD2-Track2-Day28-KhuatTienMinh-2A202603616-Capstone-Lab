"""Hardened ephemeral Python sandbox runner (network=none, read_only, cap_drop=ALL, user 65534)."""

from __future__ import annotations

import hmac
import os
import time
from typing import Any

import docker
from docker.errors import APIError
from fastapi import Depends, FastAPI, Header, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from pydantic import BaseModel, Field

SANDBOX_TOKEN = os.environ["SANDBOX_TOKEN"]
SANDBOX_IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
SANDBOX_TIMEOUT_S = int(os.environ.get("SANDBOX_TIMEOUT_S", "10"))

SANDBOX_RUNS = Counter("day28_sandbox_runs_total", "Total sandbox executions", ["outcome"])

app = FastAPI(title="vin-day28-sandbox-runner")
_docker_client: docker.DockerClient | None = None
_runtime_name: str = "runc"


def get_docker() -> docker.DockerClient:
    global _docker_client, _runtime_name
    if _docker_client is None:
        _docker_client = docker.from_env()
        info = _docker_client.info()
        runtimes = info.get("Runtimes") or {}
        _runtime_name = "runsc" if "runsc" in runtimes else (info.get("DefaultRuntime") or "runc")
    return _docker_client


def require_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing sandbox bearer token")
    tok = authorization.split(" ", 1)[1].strip()
    if not hmac.compare_digest(tok, SANDBOX_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid sandbox bearer token")


class RunRequest(BaseModel):
    code: str = Field(..., min_length=1, max_length=8000)


def _exec_container(code: str) -> dict[str, Any]:
    client = get_docker()
    t0 = time.monotonic()
    container = None
    timed_out = False
    exit_code = -1
    oom_killed = False
    actual_runtime = _runtime_name
    stdout_text = ""
    stderr_text = ""

    try:
        container = client.containers.create(
            image=SANDBOX_IMAGE,
            command=["python", "-I", "-c", code],
            network_mode="none",
            read_only=True,
            cap_drop=["ALL"],
            security_opt=["no-new-privileges:true"],
            user="65534:65534",
            pids_limit=64,
            mem_limit="128m",
            memswap_limit="128m",
            nano_cpus=500_000_000,
            tmpfs={"/tmp": "rw,noexec,nosuid,size=16m"},
            runtime=_runtime_name,
            detach=True,
        )
        container.start()
        try:
            res = container.wait(timeout=SANDBOX_TIMEOUT_S)
            exit_code = int(res.get("StatusCode", -1))
        except Exception:
            timed_out = True
            exit_code = 137
            try:
                container.kill()
            except APIError:
                pass

        container.reload()
        state = container.attrs.get("State") or {}
        oom_killed = bool(state.get("OOMKilled", False))
        actual_runtime = (container.attrs.get("HostConfig") or {}).get("Runtime") or _runtime_name

        stdout_bytes = container.logs(stdout=True, stderr=False) or b""
        stderr_bytes = container.logs(stdout=False, stderr=True) or b""
        stdout_text = stdout_bytes.decode("utf-8", errors="replace")[:4000]
        stderr_text = stderr_bytes.decode("utf-8", errors="replace")[:2000]
    finally:
        if container is not None:
            try:
                container.remove(force=True)
            except Exception:
                pass

    elapsed = round(time.monotonic() - t0, 3)
    outcome = "timeout" if timed_out else ("ok" if exit_code == 0 else "error")
    SANDBOX_RUNS.labels(outcome=outcome).inc()
    return {
        "exit_code": exit_code,
        "timed_out": timed_out,
        "stdout": stdout_text,
        "stderr": stderr_text,
        "oom_killed": oom_killed,
        "runtime": actual_runtime,
        "seconds": elapsed,
    }


@app.get("/health")
def health() -> dict[str, str]:
    get_docker()
    return {"status": "ok", "runtime": _runtime_name}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/probe", dependencies=[Depends(require_token)])
def probe() -> dict[str, str]:
    res = _exec_container("import platform; print(platform.release())")
    return {
        "kernel": res["stdout"].strip() or "unknown",
        "runtime": res["runtime"],
    }


@app.post("/run", dependencies=[Depends(require_token)])
def run_code(req: RunRequest) -> dict[str, Any]:
    return _exec_container(req.code)
