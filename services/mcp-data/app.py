"""MCP Server: mcp-data (Streamable HTTP /mcp, JWT verified per request)."""

from __future__ import annotations

import json
import os
from typing import Any

import httpx
import psycopg
from fastapi import FastAPI, Header, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from shared.auth import AuthError, extract_bearer, require_tool_role, verify_token

PG_DSN = os.environ["APP_PG_DSN"]
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000").rstrip("/")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

MCP_CALLS = Counter("day28_mcp_tool_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_agent_tool_denied_total", "Denied tool calls", ["tool", "role"])

app = FastAPI(title="vin-day28-mcp-data")

TOOLS_SPEC = [
    {
        "name": "describe_dataset",
        "description": "Mô tả lược đồ và phiên bản các bảng dữ liệu CRM/ERP/Gold/Documents trong hệ thống. Mọi vai trò đều dùng được.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Tên dataset tùy chọn (accounts, orders, credit_requests, gold, documents)."}
            },
        },
    },
    {
        "name": "read_crm",
        "description": "Đọc thông tin tài khoản khách hàng từ crm.accounts (tên, vùng, phân khúc, trạng thái, hạn mức credit_vnd). Quyền: viewer, analyst, admin.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "account_id": {"type": "string", "description": "Mã khách hàng dạng C-xxxx"},
                "region": {"type": "string", "description": "Khu vực (Hà Nội, TP.HCM, ...)"},
                "segment": {"type": "string", "enum": ["sme", "mid", "enterprise"]},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 20},
            },
        },
    },
    {
        "name": "read_erp",
        "description": "Đọc đơn hàng (kind='orders') hoặc yêu cầu hạn mức (kind='credit_requests') từ ERP. CHỈ dành cho analyst và admin (viewer bị từ chối 403).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "account_id": {"type": "string", "description": "Mã khách hàng dạng C-xxxx"},
                "kind": {"type": "string", "enum": ["orders", "credit_requests"], "default": "orders"},
                "status": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 20},
            },
        },
    },
    {
        "name": "query_gold",
        "description": "Truy vấn tầng Gold đã công bố (view='account_facts' cần account_id, hoặc view='region_summary'). Luôn kèm gold_version. Quyền: viewer, analyst, admin.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "view": {"type": "string", "enum": ["account_facts", "region_summary"], "default": "account_facts"},
                "account_id": {"type": "string", "description": "Mã khách hàng dạng C-xxxx (bắt buộc khi view='account_facts')"},
            },
        },
    },
    {
        "name": "get_lineage",
        "description": "Lấy danh sách sự kiện nguồn gốc dữ liệu (OpenLineage) và phiên bản Gold đã công bố gần nhất. Quyền: viewer, analyst, admin.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 10},
            },
        },
    },
]


def _pipeline_get(path: str) -> Any:
    with httpx.Client(timeout=20.0) as client:
        r = client.get(f"{PIPELINE_URL}{path}", headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"})
        if r.status_code == 404:
            return {"error": r.text}
        r.raise_for_status()
        return r.json()


def _exec_tool(name: str, args: dict[str, Any]) -> Any:
    if name == "describe_dataset":
        tables = _pipeline_get("/tables")
        pub = _pipeline_get("/publication")
        ds = {
            "gold_version": pub.get("gold_version"),
            "published_at": pub.get("published_at"),
            "datasets": {
                "accounts": "crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at)",
                "orders": "erp.orders (id, account_id, amount_vnd, status[draft|confirmed|paid], updated_at)",
                "credit_requests": "erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key)",
                "gold": "gold/account_facts (confirmed_total_vnd = SUM amount_vnd where status IN ('confirmed','paid')), gold/region_summary",
                "documents": "Qdrant collection 'docs' (384-dim multilingual embeddings, filtered by min_role)",
            },
            "delta_tables": tables,
        }
        target = args.get("name")
        if target and target in ds["datasets"]:
            return {"name": target, "description": ds["datasets"][target], "gold_version": pub.get("gold_version")}
        return ds

    if name == "read_crm":
        clauses = []
        params: list[Any] = []
        if args.get("account_id"):
            clauses.append("id = %s")
            params.append(str(args["account_id"]))
        if args.get("region"):
            clauses.append("region = %s")
            params.append(str(args["region"]))
        if args.get("segment"):
            clauses.append("segment = %s")
            params.append(str(args["segment"]))
        limit = max(1, min(int(args.get("limit", 20)), 100))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT id, display_name, region, segment, status, credit_vnd, updated_at::text FROM crm.accounts {where} ORDER BY id LIMIT %s"
        params.append(limit)
        with psycopg.connect(PG_DSN) as pg:
            with pg.cursor() as cur:
                cur.execute(sql, params)
                cols = [d.name for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"count": len(rows), "accounts": rows}

    if name == "read_erp":
        kind = str(args.get("kind", "orders"))
        if kind not in ("orders", "credit_requests"):
            raise ValueError("kind must be 'orders' or 'credit_requests'")
        clauses = []
        params = []
        if args.get("account_id"):
            clauses.append("account_id = %s")
            params.append(str(args["account_id"]))
        if args.get("status"):
            clauses.append("status = %s")
            params.append(str(args["status"]))
        limit = max(1, min(int(args.get("limit", 20)), 100))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        if kind == "orders":
            sql = f"SELECT id, account_id, amount_vnd, status, updated_at::text FROM erp.orders {where} ORDER BY updated_at DESC LIMIT %s"
        else:
            sql = f"SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at::text FROM erp.credit_requests {where} ORDER BY updated_at DESC LIMIT %s"
        params.append(limit)
        with psycopg.connect(PG_DSN) as pg:
            with pg.cursor() as cur:
                cur.execute(sql, params)
                cols = [d.name for d in cur.description]
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        return {"kind": kind, "count": len(rows), "records": rows}

    if name == "query_gold":
        view = str(args.get("view", "account_facts"))
        if view == "region_summary":
            return _pipeline_get("/gold/region_summary")
        if view == "account_facts":
            acc_id = args.get("account_id")
            if not acc_id:
                raise ValueError("account_id is required for view='account_facts'")
            return _pipeline_get(f"/facts/{acc_id}")
        raise ValueError("view must be 'account_facts' or 'region_summary'")

    if name == "get_lineage":
        limit = max(1, min(int(args.get("limit", 10)), 50))
        pub = _pipeline_get("/publication")
        lin = _pipeline_get(f"/lineage/events?limit={limit}")
        return {"publication": pub, "lineage": lin}

    raise ValueError(f"Unknown tool: {name}")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "server": "mcp-data"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/mcp")
async def mcp_endpoint(
    request: Request,
    authorization: str | None = Header(default=None),
    x_mcp_mcp_data_authorization: str | None = Header(default=None),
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
                "serverInfo": {"name": "mcp-data", "version": "1.0.0"},
            },
        }
    if method == "notifications/initialized":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS_SPEC}}

    if method == "tools/call":
        tool_name = params.get("name", "")
        tool_args = params.get("arguments") or {}
        auth_header = x_mcp_mcp_data_authorization or authorization
        try:
            claims = verify_token(extract_bearer(auth_header))
            require_tool_role(claims, tool_name)
        except AuthError as exc:
            if exc.status_code == 403:
                TOOL_DENIED.labels(tool=tool_name, role=claims.get("role", "unknown") if "claims" in locals() else "unknown").inc()
            MCP_CALLS.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
            raise HTTPException(status_code=exc.status_code, detail=exc.message)

        try:
            result = _exec_tool(tool_name, tool_args)
            MCP_CALLS.labels(server="mcp-data", tool=tool_name, outcome="ok").inc()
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
            MCP_CALLS.labels(server="mcp-data", tool=tool_name, outcome="error").inc()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"ERROR: {exc}"}],
                    "isError": True,
                },
            }

    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
