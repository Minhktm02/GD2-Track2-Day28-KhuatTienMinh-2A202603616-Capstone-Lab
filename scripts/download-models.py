#!/usr/bin/env python3
"""Tai mo hinh embedding da ngon ngu 384 chieu vao ./models (chay 1 lan, idempotent)."""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODELS_DIR = ROOT / "models"
DEFAULT_REPO = os.environ.get(
    "EMBEDDING_MODEL_NAME",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)


def target_dir(repo_id: str) -> Path:
    short_name = repo_id.split("/")[-1]
    return MODELS_DIR / short_name


def is_already_downloaded(dest: Path) -> bool:
    if not dest.exists():
        return False
    has_config = (dest / "config.json").exists()
    has_weights = any(
        (dest / fname).exists()
        for fname in ("model.safetensors", "pytorch_model.bin")
    )
    return has_config and has_weights


def main() -> int:
    dest = target_dir(DEFAULT_REPO)
    if is_already_downloaded(dest):
        print(f"[models] Mo hinh da ton tai tai {dest}, bo qua tai lai.")
        return 0

    try:
        from huggingface_hub import snapshot_download
    except ImportError:
        print(
            "[models] Thieu thu vien 'huggingface_hub'. Cai bang lenh:\n"
            "  python -m pip install --user huggingface_hub\n"
            "Sau do chay lai: python scripts/download-models.py",
            file=sys.stderr,
        )
        return 1

    dest.mkdir(parents=True, exist_ok=True)
    print(f"[models] Dang tai {DEFAULT_REPO} -> {dest} ...")
    snapshot_download(
        repo_id=DEFAULT_REPO,
        local_dir=str(dest),
        ignore_patterns=["*.onnx", "*.ot", "*.h5", "openvino/*", "onnx/*"],
    )
    print(f"[models] Hoan tat tai mo hinh tai {dest}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
