#!/usr/bin/env python3
"""Tai mo hinh embedding da ngon ngu 384 chieu (ONNX AVX2) vao ./models (idempotent)."""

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
ONNX_REL_PATH = "onnx/model_quint8_avx2.onnx"


def target_dir(repo_id: str) -> Path:
    return MODELS_DIR / repo_id.split("/")[-1]


def is_already_downloaded(dest: Path) -> bool:
    return (
        (dest / "config.json").exists()
        and (dest / "tokenizer.json").exists()
        and (dest / ONNX_REL_PATH).exists()
    )


def main() -> int:
    dest = target_dir(DEFAULT_REPO)
    if is_already_downloaded(dest):
        print(f"[models] Mo hinh ONNX da ton tai tai {dest}, bo qua tai lai.")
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
    print(f"[models] Dang tai {DEFAULT_REPO} (ONNX INT8 384-dim) -> {dest} ...")
    snapshot_download(
        repo_id=DEFAULT_REPO,
        local_dir=str(dest),
        allow_patterns=[
            "config.json",
            "tokenizer.json",
            "tokenizer_config.json",
            "special_tokens_map.json",
            ONNX_REL_PATH,
        ],
    )
    print(f"[models] Hoan tat tai mo hinh tai {dest}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
