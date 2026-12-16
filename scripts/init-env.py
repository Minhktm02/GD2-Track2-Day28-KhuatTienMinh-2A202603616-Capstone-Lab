#!/usr/bin/env python3
"""Khoi tao .env va .llm.env idempotent, sinh secret ngau nhien an toan (khong ghi de secret cu)."""

from __future__ import annotations

import base64
import os
import secrets
import stat
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_EXAMPLE = ROOT / ".env.example"
ENV_FILE = ROOT / ".env"
LLM_ENV_EXAMPLE = ROOT / ".llm.env.example"
LLM_ENV_FILE = ROOT / ".llm.env"

# Cac bien KHONG tu sinh (nguoi dung dien trong .llm.env)
USER_PROVIDED_KEYS = {"LLM_API_KEY", "OPENROUTER_API_KEY"}


def gen_secret(key: str) -> str:
    if key == "AIRFLOW_FERNET_KEY":
        return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
    if key == "LANGFUSE_ENCRYPTION_KEY":
        return secrets.token_hex(32)  # 64 hex chars = 32 bytes
    if key == "LANGFUSE_INIT_PROJECT_PUBLIC_KEY":
        return f"pk-lf-{secrets.token_hex(16)}"
    if key == "LANGFUSE_INIT_PROJECT_SECRET_KEY":
        return f"sk-lf-{secrets.token_hex(16)}"
    if key in {"LITELLM_MASTER_KEY", "LITELLM_AGENT_KEY", "LITELLM_RESEARCH_KEY"}:
        return f"sk-{secrets.token_hex(20)}"
    return secrets.token_hex(16)  # 32 hex chars (>= 24 ky tu)


def parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        values[k.strip()] = v.strip()
    return values


def chmod_600(path: Path) -> None:
    if os.name != "nt":
        path.chmod(stat.S_IRUSR | stat.S_IWUSR)


def sync_env() -> None:
    if not ENV_EXAMPLE.exists():
        raise FileNotFoundError(f"Khong tim thay {ENV_EXAMPLE}")

    existing = parse_env(ENV_FILE)
    output_lines: list[str] = []
    generated_count = 0

    for raw in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            output_lines.append(raw)
            continue

        key, default_val = raw.split("=", 1)
        key = key.strip()
        default_val = default_val.strip()

        if key in existing and existing[key] != "":
            val = existing[key]
        elif default_val != "":
            val = default_val
        elif key in USER_PROVIDED_KEYS:
            val = ""
        else:
            val = gen_secret(key)
            generated_count += 1

        output_lines.append(f"{key}={val}")

    ENV_FILE.write_text("\n".join(output_lines) + "\n", encoding="utf-8")
    chmod_600(ENV_FILE)

    # Write Prometheus scrape secret files inside gitignored .work/
    final_env = parse_env(ENV_FILE)
    work_dir = ROOT / ".work"
    work_dir.mkdir(parents=True, exist_ok=True)
    for fname, key in (
        ("litellm_master_key", "LITELLM_MASTER_KEY"),
        ("qdrant_api_key", "QDRANT_API_KEY"),
    ):
        p = work_dir / fname
        p.write_text(final_env.get(key, ""), encoding="utf-8")
        chmod_600(p)

    print(f"[init-env] Da dong bo {ENV_FILE.name} (sinh moi {generated_count} secret).")


def sync_llm_env() -> None:
    if LLM_ENV_FILE.exists():
        chmod_600(LLM_ENV_FILE)
        print(f"[init-env] Giu nguyen {LLM_ENV_FILE.name} hien co.")
        return

    if LLM_ENV_EXAMPLE.exists():
        content = LLM_ENV_EXAMPLE.read_text(encoding="utf-8")
    else:
        content = (
            "OPENROUTER_API_KEY=\n"
            "LLM_API_KEY=\n"
            "LLM_MODEL=openrouter/anthropic/claude-3.5-haiku\n"
        )
    LLM_ENV_FILE.write_text(content, encoding="utf-8")
    chmod_600(LLM_ENV_FILE)
    print(f"[init-env] Da tao {LLM_ENV_FILE.name} mau. Hay dien API key that truoc khi chay CP1.")


def main() -> None:
    sync_env()
    sync_llm_env()


if __name__ == "__main__":
    main()
