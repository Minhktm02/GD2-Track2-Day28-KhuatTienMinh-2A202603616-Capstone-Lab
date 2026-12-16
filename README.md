# Capstone Day 28 · Trợ lý dữ liệu nội bộ

> **Thực hiện cá nhân**: Khuất Tiến Minh — MSSV `2A202603616` — GitHub `Minhktm02` (tự đảm nhiệm toàn bộ các vai trò: Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp & Báo cáo). Xem [TEAM.md](TEAM.md).

## Tổng quan kiến trúc (22 container)

```text
Postgres(CRM,ERP) --Debezium--> Kafka --> Bronze -> Silver -> [20 SQL Contracts] -> Gold -> publish (Delta/RustFS S3, Airflow)
42 tài liệu chính sách (JSON) --> embed (LiteLLM alias `embed` -> ONNX 384-dim offline, mạng nội bộ `models`) --> Qdrant (lọc min_role)
Agent API (FastAPI + LangGraph + Postgres checkpoint + HITL interrupt/resume)
   -> LiteLLM Gateway (alias `llm`, virtual keys có budget) -> 3 MCP servers (data / knowledge / actions, verify JWT 2 lớp)
   -> sandbox-runner (Python cô lập, network=none, read_only, cap_drop=ALL, user 65534)
   -> research-agent (A2A /.well-known/agent-card.json + JSON-RPC bearer token)
Prometheus (10/10 targets + 5 SLO alerts) + Grafana (14 panels) + Langfuse v3 (ClickHouse + Redis)
```

![Tổng quan kiến trúc](assets/diagrams/overview.png)

## Cách chạy từ máy trống (<= 10 lệnh)

1. Clone repo và tạo file key LLM (không commit):
   ```bash
   git clone https://github.com/Minhktm02/GD2-Track2-Day28-KhuatTienMinh-2A202603616-Capstone-Lab.git
   cd GD2-Track2-Day28-KhuatTienMinh-2A202603616-Capstone-Lab
   cp .llm.env.example .llm.env
   ```
2. Điền API key của bạn vào `.llm.env` (`LLM_API_KEY` và `LLM_MODEL`, ví dụ `gemini/gemini-3.5-flash-lite` hoặc `openrouter/anthropic/claude-haiku-4.5`).
3. Dựng toàn bộ 22 container theo thứ tự phụ thuộc (idempotent, chạy lại không hỏng):
   ```bash
   make up
   ```
   *(Nếu không có `make` trên Windows, chạy tương đương trong WSL2 Ubuntu hoặc chạy `python scripts/init-env.py && python scripts/download-models.py && docker compose -p vin-day28 --profile core --profile data --profile agents --profile observability up -d && python scripts/bootstrap-all.py`.)*
4. Kiểm tra trạng thái & chạy bộ test chấp nhận 10 case:
   ```bash
   make status
   make verify
   make test
   ```
5. Tạm dừng hệ thống (giữ nguyên dữ liệu):
   ```bash
   make stop
   ```

## Bảng cổng dịch vụ (chỉ bind `127.0.0.1`)

| Dịch vụ | Cổng host | Ghi chú |
|---|---|---|
| `agent-api` | `127.0.0.1:28101` | API chính (`/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/sandbox/probe`, `/metrics`) |
| `airflow-webserver` | `127.0.0.1:28102` | Điều phối DAG CDC (1 phút) & Docs (10 phút) |
| `minio` (RustFS S3) | `127.0.0.1:28103` / `28104` | S3 API (`lake`, `artifacts`, `langfuse`) & Web Console |
| `grafana` | `127.0.0.1:28105` | Dashboard 14 panel tự động provisioning (`vin-day28-overview`) |
| `prometheus` | `127.0.0.1:28106` | 10/10 targets + 7 SLO recording/alert rules |
| `qdrant` | `127.0.0.1:28107` | Vector DB 384 chiều (bật `api-key`, lọc `min_role`) |
| `litellm` | `127.0.0.1:28108` | LLM Gateway (`llm`, `embed`, `/mcp`, virtual keys có budget) |
| `langfuse-web` | `127.0.0.1:28109` | Trace `agent-chat` theo `sessionId = <user>:<thread>` + span tool |
| `research-agent` | `127.0.0.1:28111` | A2A (`/.well-known/agent-card.json` công khai, JSON-RPC bearer `A2A_TOKEN`) |
| `mcp-data` | `127.0.0.1:28112` | MCP `describe_dataset`, `read_crm`, `read_erp`, `query_gold`, `get_lineage` |
| `mcp-knowledge` | `127.0.0.1:28113` | MCP `search_documents`, `get_document` |
| `mcp-actions` | `127.0.0.1:28114` | MCP `create_credit_request` (idempotent, chỉ `analyst`/`admin`) |
| `connect` (Debezium) | `127.0.0.1:28115` | Debezium PostgreSQL CDC Connector (`day28_publication`) |
| `pipeline` | `127.0.0.1:28116` | Lakehouse Delta/DuckDB + OpenLineage + Data Contracts + Qdrant embed |

## Tài liệu & Bằng chứng nộp bài
- Báo cáo chi tiết: [submission/REPORT.md](submission/REPORT.md)
- Định nghĩa chỉ số Gold (`confirmed_total_vnd`): [docs/GOLD-METRICS.md](docs/GOLD-METRICS.md)
- Bằng chứng kiểm thử CP1–CP7: [evidence/](evidence/)
