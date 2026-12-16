FROM python:3.12-slim

ARG SERVICE_DIR

WORKDIR /app

RUN pip install --no-cache-dir --default-timeout=120 \
    fastapi \
    uvicorn \
    httpx \
    PyJWT \
    "psycopg[binary]" \
    prometheus-client

COPY shared /app/shared
COPY ${SERVICE_DIR}/app.py /app/app.py

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
