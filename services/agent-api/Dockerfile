FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir --default-timeout=120 \
    fastapi \
    uvicorn \
    httpx \
    PyJWT \
    "psycopg[binary,pool]" \
    prometheus-client \
    langchain-core \
    langchain-openai \
    langgraph \
    langgraph-checkpoint-postgres

COPY shared /app/shared
COPY services/agent-api/app.py /app/app.py

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
