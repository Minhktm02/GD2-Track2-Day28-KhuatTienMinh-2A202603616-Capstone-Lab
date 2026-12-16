"""MCP Server: mcp-knowledge (Qdrant semantic search with role filtering inside Qdrant)."""

from __future__ import annotations

import json
import os
from typing import Any

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from shared.auth import AuthError, allowed_doc_roles, extract_bearer, require_tool_role, verify_token

QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000").rstrip("/")
LITELLM_API_KEY = os.environ["LITELLM_AGENT_KEY"]

MCP_CALLS = Counter("day28_mcp_tool_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_agent_tool_denied_total", "Denied tool calls", ["tool", "role"])

app = FastAPI(title="vin-day28-mcp-knowledge")

TOOLS_SPEC = [
    {
        "name": "search_documents",
        "description": "Tìm kiếm ngữ nghĩa tài liệu chính sách nội bộ trong Qdrant (lọc theo vai trò min_role trực tiếp trong Qdrant). Quyền: viewer, analyst, admin, research.",
        "inputSchema": {
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string", "description": "Câu hỏi hoặc từ khóa tìm kiếm tiếng Việt"},
                "top_k": {"type": "integer", "minimum": 1, "maximum": 10, "default": 5},
                "category": {
                    "type": "string",
                    "enum": ["credit", "order", "data", "ops", "privacy", "agent", "vendor"],
                },
            },
        },
    },
    {
        "name": "get_document",
        "description": "Đọc toàn bộ nội dung một tài liệu chính sách theo mã doc_id (vd. DOC-CREDIT-01, DOC-VENDOR-07). Kiểm tra quyền min_role. Quyền: viewer, analyst, admin, research.",
        "inputSchema": {
            "type": "object",
            "required": ["doc_id"],
            "properties": {
                "doc_id": {"type": "string", "description": "Mã tài liệu dạng DOC-..."},
            },
        },
    },
]


def _embed_query(text: str) -> list[float]:
    with httpx.Client(timeout=30.0) as client:
        r = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers={"Authorization": f"Bearer {LITELLM_API_KEY}", "Content-Type": "application/json"},
            json={"model": "embed", "input": [text]},
        )
        r.raise_for_status()
        vec = r.json()["data"][0]["embedding"]
        if len(vec) != 384:
            raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
        return vec


def _search_documents(query: str, top_k: int, category: str | None, role: str) -> dict[str, Any]:
    vec = _embed_query(query)
    allowed = allowed_doc_roles(role)
    must_filters: list[dict[str, Any]] = [
        {"key": "min_role", "match": {"any": allowed}},
    ]
    if category:
        must_filters.append({"key": "category", "match": {"value": category}})

    with httpx.Client(timeout=20.0) as client:
        r = client.post(
            f"{QDRANT_URL}/collections/docs/points/search",
            headers={"api-key": QDRANT_API_KEY, "Content-Type": "application/json"},
            json={
                "vector": vec,
                "limit": max(1, min(top_k, 10)),
                "with_payload": True,
                "filter": {"must": must_filters},
            },
        )
        r.raise_for_status()
        hits = r.json().get("result", [])

    docs = [
        {
            "doc_id": h["payload"]["doc_id"],
            "title": h["payload"]["title"],
            "category": h["payload"]["category"],
            "min_role": h["payload"]["min_role"],
            "score": round(float(h.get("score", 0.0)), 4),
            "content": h["payload"]["content"],
        }
        for h in hits
    ]
    return {"query": query, "role": role, "count": len(docs), "documents": docs}


def _get_document(doc_id: str, role: str) -> dict[str, Any]:
    allowed = set(allowed_doc_roles(role))
    with httpx.Client(timeout=20.0) as client:
        r = client.post(
            f"{QDRANT_URL}/collections/docs/points/scroll",
            headers={"api-key": QDRANT_API_KEY, "Content-Type": "application/json"},
            json={
                "limit": 1,
                "with_payload": True,
                "with_vector": False,
                "filter": {"must": [{"key": "doc_id", "match": {"value": doc_id}}]},
            },
        )
        r.raise_for_status()
        pts = r.json().get("result", {}).get("points", [])

    if not pts:
        raise ValueError(f"Document '{doc_id}' not found")
    payload = pts[0]["payload"]
    if payload.get("min_role") not in allowed:
        raise AuthError(403, f"Role '{role}' cannot access document '{doc_id}' (min_role={payload.get('min_role')})")
    return {
        "doc_id": payload["doc_id"],
        "title": payload["title"],
        "category": payload["category"],
        "min_role": payload["min_role"],
        "content": payload["content"],
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "server": "mcp-knowledge"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/mcp")
async def mcp_endpoint(
    request: Request,
    authorization: str | None = Header(default=None),
    x_mcp_mcp_knowledge_authorization: str | None = Header(default=None),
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
                "serverInfo": {"name": "mcp-knowledge", "version": "1.0.0"},
            },
        }
    if method == "notifications/initialized":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS_SPEC}}

    if method == "tools/call":
        tool_name = params.get("name", "")
        tool_args = params.get("arguments") or {}
        auth_header = x_mcp_mcp_knowledge_authorization or authorization
        try:
            claims = verify_token(extract_bearer(auth_header))
            require_tool_role(claims, tool_name)
        except AuthError as exc:
            if exc.status_code == 403:
                TOOL_DENIED.labels(tool=tool_name, role=claims.get("role", "unknown") if "claims" in locals() else "unknown").inc()
            MCP_CALLS.labels(server="mcp-knowledge", tool=tool_name, outcome="denied").inc()
            raise HTTPException(status_code=exc.status_code, detail=exc.message)

        try:
            role = claims["role"]
            if tool_name == "search_documents":
                result = _search_documents(
                    query=str(tool_args.get("query", "")),
                    top_k=int(tool_args.get("top_k", 5)),
                    category=tool_args.get("category"),
                    role=role,
                )
            elif tool_name == "get_document":
                result = _get_document(doc_id=str(tool_args.get("doc_id", "")), role=role)
            else:
                raise ValueError(f"Unknown tool: {tool_name}")
            MCP_CALLS.labels(server="mcp-knowledge", tool=tool_name, outcome="ok").inc()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
                    "structuredContent": result,
                    "isError": False,
                },
            }
        except AuthError as exc:
            TOOL_DENIED.labels(tool=tool_name, role=claims.get("role", "unknown")).inc()
            MCP_CALLS.labels(server="mcp-knowledge", tool=tool_name, outcome="denied").inc()
            raise HTTPException(status_code=exc.status_code, detail=exc.message)
        except Exception as exc:
            MCP_CALLS.labels(server="mcp-knowledge", tool=tool_name, outcome="error").inc()
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"ERROR: {exc}"}],
                    "isError": True,
                },
            }

    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
