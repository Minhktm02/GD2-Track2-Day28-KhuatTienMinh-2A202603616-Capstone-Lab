"""MCP Server: mcp-actions (idempotent create_credit_request, analyst/admin ONLY)."""

from __future__ import annotations

import hashlib
import json
import os
import re
from typing import Any

import psycopg
from fastapi import FastAPI, Header, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from shared.auth import AuthError, extract_bearer, require_tool_role, verify_token

PG_DSN = os.environ["APP_PG_DSN"]
ACCOUNT_RX = re.compile(r"^C-[0-9]+$")
MAX_REQUESTED_VND = 5_000_000_000

MCP_CALLS = Counter("day28_mcp_tool_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_agent_tool_denied_total", "Denied tool calls", ["tool", "role"])

app = FastAPI(title="vin-day28-mcp-actions")

TOOLS_SPEC = [
    {
        "name": "create_credit_request",
        "description": (
            "Tạo yêu cầu nâng hạn mức tín dụng trong erp.credit_requests (idempotent theo idempotency_key). "
            "CHỈ dành cho analyst và admin (viewer bị từ chối 403). Giới hạn 0 < requested_vnd <= 5.000.000.000 VND."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["account_id", "requested_vnd", "reason", "idempotency_key"],
            "properties": {
                "account_id": {"type": "string", "description": "Mã khách hàng dạng C-xxxx"},
                "requested_vnd": {"type": "integer", "minimum": 1, "maximum": 5000000000},
                "reason": {"type": "string", "minLength": 3, "maxLength": 500},
                "idempotency_key": {"type": "string", "minLength": 8, "maxLength": 80},
            },
        },
    }
]


def _derive_request_id(idempotency_key: str) -> str:
    num = int(hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:8], 16) % 890000 + 100000
    return f"R-{num}"


def _create_credit_request(args: dict[str, Any]) -> dict[str, Any]:
    account_id = str(args.get("account_id", "")).strip()
    if not ACCOUNT_RX.match(account_id):
        raise ValueError(f"Invalid account_id '{account_id}', expected C-<digits>")

    try:
        requested_vnd = int(args.get("requested_vnd", 0))
    except (TypeError, ValueError) as exc:
        raise ValueError("requested_vnd must be an integer") from exc
    if requested_vnd <= 0 or requested_vnd > MAX_REQUESTED_VND:
        raise ValueError(f"requested_vnd must be in (0, {MAX_REQUESTED_VND}]")

    reason = str(args.get("reason", "")).strip()
    if len(reason) < 3:
        raise ValueError("reason must be non-empty (>= 3 chars)")

    idem_key = str(args.get("idempotency_key", "")).strip()
    if not (8 <= len(idem_key) <= 80):
        raise ValueError("idempotency_key length must be between 8 and 80 characters")

    with psycopg.connect(PG_DSN) as pg:
        with pg.cursor() as cur:
            # 1. Check account exists
            cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (account_id,))
            if cur.fetchone() is None:
                raise ValueError(f"Account '{account_id}' does not exist in crm.accounts")

            # 2. Check idempotency replay first
            cur.execute(
                "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (idem_key,),
            )
            existing = cur.fetchone()
            if existing is not None:
                return {
                    "request_id": existing[0],
                    "status": existing[1],
                    "created": False,
                    "idempotent_replay": True,
                }

            # 3. Deterministic request_id + INSERT ONLY (agent_app has INSERT only)
            req_id = _derive_request_id(idem_key)
            cur.execute(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key)
                VALUES (%s, %s, %s, %s, 'submitted', %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
                """,
                (req_id, account_id, requested_vnd, reason, idem_key),
            )
            inserted = cur.fetchone()
            pg.commit()
            if inserted is not None:
                return {
                    "request_id": inserted[0],
                    "status": inserted[1],
                    "created": True,
                    "idempotent_replay": False,
                }

            # Concurrent replay fallback
            cur.execute(
                "SELECT id, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (idem_key,),
            )
            row = cur.fetchone()
            return {
                "request_id": row[0],
                "status": row[1],
                "created": False,
                "idempotent_replay": True,
            }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "server": "mcp-actions"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/mcp")
async def mcp_endpoint(
    request: Request,
    authorization: str | None = Header(default=None),
    x_mcp_mcp_actions_authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    body = await request.json()
    req_id = body.get("id")
    method = body.get("method")
    params = body.get("params") or {}

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mcp-actions", "version": "1.0.0"},
            },
        }
    if method == "notifications/initialized":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS_SPEC}}

    if method == "tools/call":
        tool_name = params.get("name", "")
        tool_args = params.get("arguments") or {}
        auth_header = x_mcp_mcp_actions_authorization or authorization
        try:
            claims = verify_token(extract_bearer(auth_header))
            require_tool_role(claims, tool_name)
        except AuthError as exc:
            if exc.status_code == 403:
                TOOL_DENIED.labels(tool=tool_name, role=claims.get("role", "unknown") if "claims" in locals() else "unknown").inc()
            MCP_CALLS.labels(server="mcp-actions", tool=tool_name, outcome="denied").inc()
            raise HTTPException(status_code=exc.status_code, detail=exc.message)

        try:
            if tool_name != "create_credit_request":
                raise ValueError(f"Unknown tool: {tool_name}")
            result = _create_credit_request(tool_args)
            MCP_CALLS.labels(server="mcp-actions", tool=tool_name, outcome="ok").inc()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
                    "structuredContent": result,
                    "isError": False,
                },
            }
        except Exception as exc:
            MCP_CALLS.labels(server="mcp-actions", tool=tool_name, outcome="error").inc()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"ERROR: {exc}"}],
                    "isError": True,
                },
            }

    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
