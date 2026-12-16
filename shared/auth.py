"""Shared JWT (HS256) and RBAC helpers for agent-api, 3 MCP servers, and research-agent."""

from __future__ import annotations

import os
import time
from typing import Any

import jwt

JWT_ISSUER = "vin-day28"
JWT_ALGORITHM = "HS256"
VALID_ROLES = {"viewer", "analyst", "admin", "research"}

TOOL_ROLES: dict[str, set[str]] = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}

ROLE_DOC_ACCESS: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}


class AuthError(Exception):
    def __init__(self, status_code: int, message: str):
        super().__init__(message)
        self.status_code = status_code
        self.message = message


def _secret() -> str:
    sec = os.environ.get("JWT_SECRET", "")
    if not sec:
        raise RuntimeError("JWT_SECRET is not configured")
    return sec


def issue_token(sub: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Invalid role: {role}")
    now = int(time.time())
    payload = {
        "iss": JWT_ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    return jwt.encode(payload, _secret(), algorithm=JWT_ALGORITHM)


def verify_token(token: str) -> dict[str, Any]:
    if not token:
        raise AuthError(401, "Missing JWT token")
    try:
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=[JWT_ALGORITHM],
            issuer=JWT_ISSUER,
            options={"require": ["exp", "sub", "role", "iss"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AuthError(401, "Token expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError(401, f"Invalid token: {exc}") from exc

    role = claims.get("role")
    if role not in VALID_ROLES:
        raise AuthError(403, f"Unknown role: {role}")
    return claims


def extract_bearer(authorization: str | None) -> str:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise AuthError(401, "Missing Bearer Authorization header")
    return authorization.split(" ", 1)[1].strip()


def require_tool_role(claims: dict[str, Any], tool_name: str) -> None:
    role = claims.get("role", "")
    allowed = TOOL_ROLES.get(tool_name)
    if allowed is None:
        raise AuthError(404, f"Unknown tool: {tool_name}")
    if role not in allowed:
        raise AuthError(403, f"Role '{role}' is not allowed to call '{tool_name}'")


def allowed_doc_roles(role: str) -> list[str]:
    return ROLE_DOC_ACCESS.get(role, ["viewer"])
