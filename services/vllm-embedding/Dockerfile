FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir --default-timeout=120 \
    fastapi \
    uvicorn \
    onnxruntime \
    tokenizers \
    numpy \
    prometheus-client

COPY app.py /app/app.py

ENV MODEL_PATH=/models/paraphrase-multilingual-MiniLM-L12-v2 \
    ONNX_FILE=onnx/model_quint8_avx2.onnx \
    SERVED_MODEL_NAME=embed \
    MAX_SEQ_LEN=512

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
