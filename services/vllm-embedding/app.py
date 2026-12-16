"""OpenAI-compatible /v1/embeddings server using ONNX Runtime (offline, 384-dim multilingual)."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Union

import numpy as np
import onnxruntime as ort
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from tokenizers import Tokenizer

MODEL_PATH = Path(os.environ.get("MODEL_PATH", "/models/paraphrase-multilingual-MiniLM-L12-v2"))
ONNX_FILE = os.environ.get("ONNX_FILE", "onnx/model_quint8_avx2.onnx")
SERVED_MODEL_NAME = os.environ.get("SERVED_MODEL_NAME", "embed")
MAX_SEQ_LEN = int(os.environ.get("MAX_SEQ_LEN", "512"))

app = FastAPI(title="day28-embedding-server")
_session: ort.InferenceSession | None = None
_tokenizer: Tokenizer | None = None
_input_names: set[str] = set()
_embed_dim: int = 384


@app.on_event("startup")
def load_model() -> None:
    global _session, _tokenizer, _input_names, _embed_dim
    tok_path = MODEL_PATH / "tokenizer.json"
    onnx_path = MODEL_PATH / ONNX_FILE
    if not tok_path.exists() or not onnx_path.exists():
        raise RuntimeError(f"Missing model files in {MODEL_PATH} (need tokenizer.json and {ONNX_FILE})")

    _tokenizer = Tokenizer.from_file(str(tok_path))
    _tokenizer.enable_truncation(max_length=MAX_SEQ_LEN)
    _tokenizer.enable_padding(pad_id=1, pad_token="<pad>")

    sess_opts = ort.SessionOptions()
    sess_opts.intra_op_num_threads = 2
    sess_opts.inter_op_num_threads = 1
    _session = ort.InferenceSession(str(onnx_path), sess_options=sess_opts, providers=["CPUExecutionProvider"])
    _input_names = {inp.name for inp in _session.get_inputs()}

    # Warmup & detect dimension
    probe = _encode(["warmup"])
    _embed_dim = int(probe.shape[1])


def _encode(texts: list[str]) -> np.ndarray:
    assert _tokenizer is not None and _session is not None
    encodings = _tokenizer.encode_batch(texts)
    input_ids = np.array([e.ids for e in encodings], dtype=np.int64)
    attention_mask = np.array([e.attention_mask for e in encodings], dtype=np.int64)
    feeds: dict[str, np.ndarray] = {
        "input_ids": input_ids,
        "attention_mask": attention_mask,
    }
    if "token_type_ids" in _input_names:
        feeds["token_type_ids"] = np.zeros_like(input_ids, dtype=np.int64)

    outputs = _session.run(None, feeds)
    token_embeddings = outputs[0]  # (batch, seq_len, 384)
    mask_expanded = np.expand_dims(attention_mask, axis=-1).astype(np.float32)
    summed = np.sum(token_embeddings * mask_expanded, axis=1)
    counts = np.clip(np.sum(mask_expanded, axis=1), a_min=1e-9, a_max=None)
    pooled = summed / counts
    norms = np.clip(np.linalg.norm(pooled, axis=1, keepdims=True), a_min=1e-12, a_max=None)
    return (pooled / norms).astype(np.float32)


class EmbeddingRequest(BaseModel):
    model: str = SERVED_MODEL_NAME
    input: Union[str, list[str]]
    encoding_format: str | None = "float"


@app.get("/health")
def health() -> dict[str, object]:
    if _session is None or _tokenizer is None:
        raise HTTPException(status_code=503, detail="model not loaded")
    return {"status": "ok", "model": SERVED_MODEL_NAME, "dim": _embed_dim}


@app.get("/v1/models")
def list_models() -> dict[str, object]:
    return {
        "object": "list",
        "data": [
            {
                "id": SERVED_MODEL_NAME,
                "object": "model",
                "created": int(time.time()),
                "owned_by": "vin-day28",
            }
        ],
    }


@app.post("/v1/embeddings")
def create_embeddings(req: EmbeddingRequest) -> dict[str, object]:
    if _session is None or _tokenizer is None:
        raise HTTPException(status_code=503, detail="model not loaded")
    texts = [req.input] if isinstance(req.input, str) else list(req.input)
    if not texts:
        raise HTTPException(status_code=400, detail="input must not be empty")

    vectors = _encode(texts)
    data = [
        {"object": "embedding", "index": idx, "embedding": vec.tolist()}
        for idx, vec in enumerate(vectors)
    ]
    approx_tokens = sum(max(1, len(t.split())) for t in texts)
    return {
        "object": "list",
        "data": data,
        "model": req.model or SERVED_MODEL_NAME,
        "usage": {"prompt_tokens": approx_tokens, "total_tokens": approx_tokens},
    }
