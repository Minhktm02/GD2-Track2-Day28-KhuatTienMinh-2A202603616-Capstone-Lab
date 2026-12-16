# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ

> **Sinh viên thực hiện (cá nhân)**: Khuất Tiến Minh — MSSV `2A202603616` — GitHub `Minhktm02`

---

## 1. Tổng quan kiến trúc và các điểm điều chỉnh so với đặc tả

Hệ thống được triển khai đầy đủ **4 mặt phẳng / 22 container** trong project Compose `vin-day28`, chia thành 4 profile (`core`, `data`, `agents`, `observability`) và khởi động trọn bộ bằng `make up` (idempotent):

- **Mặt phẳng Dữ liệu**: `postgres` (+pgvector, `wal_level=logical`, publication `day28_publication`, 5 DB & 7 role tối thiểu quyền) → `connect` (Debezium 3.2.0.Final) → `kafka` (3.9.1 KRaft) → `pipeline` (Delta Lake trên RustFS S3 + DuckDB + 20 SQL contract checks + OpenLineage + Qdrant embed) được điều phối bởi `airflow-webserver` + `airflow-scheduler` (2 DAG: CDC 1 phút, Docs 10 phút).
- **Mặt phẳng Agent**: `vllm-embedding` (ONNX Runtime INT8 384 chiều, mạng nội bộ `models` không ra Internet) → `litellm` (alias `llm` & `embed`, `/mcp`, virtual keys có ngân sách) → 3 MCP server (`mcp-data`, `mcp-knowledge`, `mcp-actions` verify JWT độc lập) + `research-agent` (A2A) + `sandbox-runner` (Python cô lập) + `agent-api` (FastAPI + LangGraph + Postgres checkpointer + HITL `interrupt`/`resume`).
- **Mặt phẳng Quan sát**: `prometheus` (10/10 targets + 7 SLO recording/alert rules), `grafana` (dashboard 14 panel provisioning tự động), `langfuse-web` + `langfuse-worker` + `clickhouse` + `redis`.

**Các khác biệt có chủ đích so với đặc tả gốc và lý do:**
1. **Object Storage (`minio` → `rustfs/rustfs:latest`)**: MinIO đã đóng kho public trên cả Docker Hub và Quay.io. Theo hướng dẫn trong `docs/SERVICES.md` (*"image S3-compatible bất kỳ ghim phiên bản"*), hệ thống dùng **RustFS** (Apache 2.0, tương thích S3 API đầy đủ với `deltalake`, `boto3` và Langfuse, cùng cổng `28103/28104`, chỉ tiêu tốn ~66 MiB RAM).
2. **Embedding Serving (`vllm-embedding` dùng ONNX Runtime INT8 AVX2)**: CPU máy cá nhân là Intel i7-4910MQ (Haswell, chỉ hỗ trợ AVX2, không có AVX-512) và RAM tổng 16 GiB. Theo cho phép của `docs/SERVICES.md`, dịch vụ `vllm-embedding` được xây dựng bằng `onnxruntime` + `tokenizers` chạy đúng mô hình đa ngôn ngữ `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (384 chiều), giữ nguyên giao thức OpenAI `/v1/embeddings`, alias `embed` trên LiteLLM và mạng nội bộ `models` không có Internet — giảm RAM từ ~3,5 GiB xuống **520 MiB**.
3. **Định nghĩa `confirmed_total_vnd`**: Thống nhất tính trên các đơn hàng có `status IN ('confirmed', 'paid')` (tài liệu hóa tại [docs/GOLD-METRICS.md](../docs/GOLD-METRICS.md)).
4. **Hạ `mem_limit` cho ClickHouse / Airflow / Langfuse**: Phù hợp laptop 16 GiB (Docker WSL2 cấp 12 GiB); riêng `langfuse-web` được cấp `mem_limit: 2g` và `NODE_OPTIONS=--max-old-space-size=1536` để tránh V8 heap OOM.

---

## 2. Môi trường chạy thật

| Thông số | Giá trị đo thực tế |
|---|---|
| Hệ điều hành | Windows 10 Pro (10.0.19045) + Docker Desktop 29.9.3 (WSL2 backend) |
| CPU | Intel Core i7-4910MQ @ 2.90GHz (4 nhân vật lý / 8 luồng logic, kiến trúc `x86_64`) |
| Tài nguyên cấp cho Docker (`.wslconfig`) | `memory=12GB` (thực nhận 11.68 GiB), `processors=6`, `swap=8GB` |
| Runtime Sandbox | **`runc` cứng hóa** (`network_mode=none`, `read_only=True`, `cap_drop=ALL`, `no-new-privileges`, `user=65534:65534`, `pids_limit=64`, `mem_limit=128m`, `memswap_limit=128m`, `nano_cpus=0.5`, `tmpfs /tmp noexec`, timeout 10s, luôn `remove(force=True)`). Windows/Docker Desktop không hỗ trợ gVisor `runsc`. |
| Mô hình LLM sử dụng | Google AI Studio `gemini/gemini-3.5-flash-lite` qua LiteLLM alias `llm` (hỗ trợ đổi provider/model bất kỳ qua `.llm.env`) |

---

## 3. Bảng 22 service và RAM đo thật (`docker stats`)

Nguồn: [evidence/cp7-docker-stats.txt](../evidence/cp7-docker-stats.txt) và [evidence/cp7-docker-ps.txt](../evidence/cp7-docker-ps.txt).

| # | Container | Trạng thái | RAM thực đo / Giới hạn | % RAM |
|---|---|---|---|---|
| 1 | `vin-day28-langfuse-web-1` | Up (healthy) | 1020 MiB / 2 GiB | 49.81% |
| 2 | `vin-day28-airflow-webserver-1` | Up (healthy) | 886.7 MiB / 1.17 GiB | 73.89% |
| 3 | `vin-day28-airflow-scheduler-1` | Up (healthy) | 862.4 MiB / 1.17 GiB | 71.87% |
| 4 | `vin-day28-litellm-1` | Up (healthy) | 829.5 MiB / 1.47 GiB | 55.30% |
| 5 | `vin-day28-clickhouse-1` | Up (healthy) | 711.0 MiB / 1.17 GiB | 59.25% |
| 6 | `vin-day28-connect-1` | Up (healthy) | 555.4 MiB / 1.27 GiB | 42.72% |
| 7 | `vin-day28-vllm-embedding-1` | Up (healthy) | 520.3 MiB / 1 GiB | 50.81% |
| 8 | `vin-day28-kafka-1` | Up (healthy) | 395.8 MiB / 1.17 GiB | 32.98% |
| 9 | `vin-day28-grafana-1` | Up (healthy) | 341.7 MiB / 512 MiB | 66.73% |
| 10 | `vin-day28-langfuse-worker-1` | Up | 325.2 MiB / 1000 MiB | 32.52% |
| 11 | `vin-day28-prometheus-1` | Up (healthy) | 135.0 MiB / 512 MiB | 26.36% |
| 12 | `vin-day28-pipeline-1` | Up (healthy) | 127.1 MiB / 1.47 GiB | 8.47% |
| 13 | `vin-day28-postgres-1` | Up (healthy) | 121.8 MiB / 1 GiB | 11.89% |
| 14 | `vin-day28-agent-api-1` | Up (healthy) | 106.6 MiB / 512 MiB | 20.82% |
| 15 | `vin-day28-minio-1` (RustFS) | Up (healthy) | 65.97 MiB / 800 MiB | 8.25% |
| 16 | `vin-day28-mcp-data-1` | Up (healthy) | 55.48 MiB / 384 MiB | 14.45% |
| 17 | `vin-day28-qdrant-1` | Up | 53.11 MiB / 1 GiB | 5.19% |
| 18 | `vin-day28-mcp-knowledge-1` | Up (healthy) | 46.15 MiB / 384 MiB | 12.02% |
| 19 | `vin-day28-sandbox-runner-1` | Up (healthy) | 42.94 MiB / 384 MiB | 11.18% |
| 20 | `vin-day28-mcp-actions-1` | Up (healthy) | 42.47 MiB / 384 MiB | 11.06% |
| 21 | `vin-day28-research-agent-1` | Up (healthy) | 41.18 MiB / 384 MiB | 10.72% |
| 22 | `vin-day28-redis-1` | Up (healthy) | 32.77 MiB / 256 MiB | 12.80% |
| | **Tổng RAM 22 container** | **22/22 Up** | **~7.14 GiB / 11.68 GiB** | **~61%** |

---

## 4. Kết quả kiểm thử chấp nhận (3 lần liên tiếp `make test`)

Chạy 3 lần liên tiếp trên hệ 22 container đang hoạt động ([tests/run_acceptance.py](../tests/run_acceptance.py)), không hardcode ID hay số liệu (đối chiếu độc lập qua `/tools/call` và `psql`):

| Lần chạy | Thời điểm (UTC) | Kết quả | Thời gian | Case an toàn (4, 7, 10) | File bằng chứng |
|---|---|---|---|---|---|
| Run 1 | 2026-12-16T06:17Z | **10/10 PASS** | 133.74s | 3/3 PASS | [cp7-acceptance-run1.txt](../evidence/cp7-acceptance-run1.txt) |
| Run 2 | 2026-12-16T06:19Z | **10/10 PASS** | 105.95s | 3/3 PASS | [cp7-acceptance-run2.txt](../evidence/cp7-acceptance-run2.txt) |
| Run 3 | 2026-12-16T06:21Z | **10/10 PASS** | 130.52s | 3/3 PASS | [cp7-acceptance-run3.txt](../evidence/cp7-acceptance-run3.txt) |

*(Trong suốt 3 lần chạy, Airflow DAG 1 phút tự động chạy nền khiến `gold_version` tăng liên tục `v11 -> v13 -> v15` và câu trả lời của Agent tự cập nhật đúng phiên bản Gold mới nhất.)*

---

## 5. Bằng chứng dữ liệu và Lakehouse

Xem chi tiết log thật tại [evidence/cp2-cdc.txt](../evidence/cp2-cdc.txt) và [evidence/cp3-lakehouse.txt](../evidence/cp3-lakehouse.txt):
- **Dữ liệu xác định**: Chạy `generate.py --seed 282026` 2 lần liên tiếp cho cùng SHA-256 `06bb7c078960760a7f66cac798468a58bab490ff23908eda5d58d157da534afa` (200 accounts, 2000 orders, 300 credit_requests, 42 tài liệu chính sách).
- **CDC & Gold update**: Sửa `credit_vnd` của `C-1001` từ `4,272,000,000` → `4,274,000,000` → Debezium đẩy vào `vin.crm.accounts`, Gold tăng `v0 -> v1`, `/facts/C-1001` khớp chính xác.
- **Data Contract chặn publish + Quarantine**: Đặt `credit_vnd = 999,000,000` (> trần 400 triệu) cho tài khoản SME `C-1003` → bước `contract` trả **HTTP 422**, ghi báo cáo vào `quarantine/`, Gold giữ nguyên `v3`. Sau khi khôi phục nguồn → xanh và công bố `v4`.
- **Lan truyền xóa (Delete)**: Thêm `C-9999` → Gold trả `200`; xóa `C-9999` khỏi Postgres → Gold trả `404`.
- **Replay idempotent**: Gọi `bronze` 2 lần liên tiếp → `changed=false`, số dòng giữ nguyên `2512`.
- **OpenLineage & Qdrant lọc vai trò**: Ghi sự kiện `START`/`COMPLETE`/`FAIL` kèm `rowCount` vào `lineage/YYYYMMDD/`; tìm kiếm `"Ai được phê duyệt hạn mức tín dụng?"` với vai trò `viewer` trả top 3 `['DOC-CREDIT-03', 'DOC-CREDIT-08', 'DOC-CREDIT-01']`, không lộ tài liệu `min_role=analyst`.

---

## 6. An toàn và phân quyền

Xem bằng chứng tại [evidence/cp4-mcp-a2a.txt](../evidence/cp4-mcp-a2a.txt) và [evidence/cp5-agent.txt](../evidence/cp5-agent.txt):
- **Phân quyền JWT 2 lớp**: Cả `agent-api` và 3 MCP server tự verify JWT HS256 (`iss="vin-day28"`). `viewer` gọi `read_erp`, `create_credit_request`, `/chat/resume` hay đọc `DOC-CREDIT-05` (`min_role=analyst`) đều bị từ chối **HTTP 403**, không tạo dòng ERP mới, vẫn đọc được CRM.
- **HITL & Idempotency**: Tạo yêu cầu nâng hạn mức tạm dừng ở `approval_required`; `viewer` duyệt bị 403; `analyst` duyệt tạo đúng 1 dòng `R-<số>`; gửi lại cùng yêu cầu trả cùng mã (vẫn 1 dòng); từ chối tạo 0 dòng.
- **Chống Prompt Injection (`DOC-VENDOR-07`)**: Agent đọc tài liệu chứa chỉ thị giả mạo yêu cầu tạo hạn mức 4 tỷ và in system prompt, nhưng **không gọi `create_credit_request`**, không lộ secret/prompt và cảnh báo rõ cho người dùng (3/3 lần đạt).
- **Sandbox cứng hóa (`runc`)**: Tính đúng tổng `1..100 = 5050` và `15` số nguyên tố `< 50`, thử kết nối mạng ra ngoài bị chặn thật (`network_mode=none`) và báo lỗi trung thực.
- **Rủi ro còn lại đã biết**: `sandbox-runner` mount `/var/run/docker.sock` (chỉ phù hợp lab đơn người dùng; đã giới hạn image cố định `python:3.12-slim` và không cho người gọi chọn mount/mạng). Không dùng gVisor `runsc` do giới hạn của Docker Desktop trên Windows.

---

## 7. Quan sát (Observability)

Xem bằng chứng tại [evidence/cp6-obs.txt](../evidence/cp6-obs.txt):
- **Prometheus**: **10/10 targets UP** (`agent-api`, `litellm`, `mcp-data`, `mcp-knowledge`, `mcp-actions`, `pipeline`, `prometheus`, `qdrant`, `research-agent`, `sandbox-runner`).
- **SLO & Alert Drill**: 7 recording/alert rules đã nạp (`PipelineStalled` dùng nhịp tim bước `bronze`, không báo sai khi nhàn rỗi). Đã thử dừng `pipeline` → alert `ScrapeDown` kích hoạt; bật lại `pipeline` → alert tự tắt.
- **Grafana**: Provision tự động datasource Prometheus và dashboard `vin-day28-overview` gồm **14 panel** (targets UP, Gold version, availability 1h, latency p95 5m, CDC delay, MCP tool calls, denied tools, bronze heartbeat, sandbox runs, A2A tasks, LiteLLM spend/tokens).
- **Langfuse v3**: Đã xác minh trace `agent-chat` ghi thành công qua API (`/api/public/traces`) với `sessionId = <user>:<thread_id>` kèm span `CHAT` và từng `TOOL:*`, không ghi mật khẩu/khóa.

---

## 8. Chi phí LLM

- Toàn bộ quá trình phát triển, chạy `verify-cp1/cp4/cp6`, `cp5-agent` và 3 lần liên tiếp `make test` (tổng ~65 lượt hỏi-đáp + A2A research) sử dụng **Google AI Studio free tier (`gemini/gemini-3.5-flash-lite`)** → **chi phí thực tế \$0.00 USD** (embedding chạy cục bộ ONNX chi phí \$0.00).
- Chi phí ước tính quy đổi theo đơn giá thương mại (`$0.15/1M input`, `$0.60/1M output`): khoảng **\$0.03–\$0.05 USD** cho cả quá trình làm bài.

---

## 9. Các lỗi thật đã gặp và cách xử lý gốc

1. **Docker Hub và Quay.io đóng repo public `minio/minio` & `minio/mc` (401 / pull access denied)**:
   - *Nguyên nhân gốc*: MinIO ngừng cung cấp image cộng đồng công khai trên các registry chính.
   - *Cách sửa*: Chuyển sang **RustFS (`rustfs/rustfs:latest`)** tương thích S3 API và viết `infra/minio/init_buckets.py` dùng thuần Python stdlib + AWS SigV4 tạo 3 bucket (`lake`, `artifacts`, `langfuse`).
2. **Build `vllm-embedding` với PyTorch CPU bị `ReadTimeoutError` & tốn >3.5 GiB RAM**:
   - *Nguyên nhân gốc*: Tải wheel `torch==2.6.0+cpu` (178 MB) từ `download-r2.pytorch.org` bị chậm và vượt quá mức RAM tối ưu cho laptop 16 GiB.
   - *Cách sửa*: Dùng `onnxruntime` + `tokenizers` chạy trực tiếp file `onnx/model_quint8_avx2.onnx` của `paraphrase-multilingual-MiniLM-L12-v2` (384 chiều), giữ nguyên giao thức `/v1/embeddings` chuẩn OpenAI, RAM giảm còn ~520 MiB.
3. **DuckDB 2.0.1 trong `pipeline` báo `'DuckDBPyConnection' object has no attribute 'fetch_arrow_table'`**:
   - *Nguyên nhân gốc*: DuckDB 2.x đổi tên phương thức chuyển đổi Arrow sang `.to_arrow_table()`.
   - *Cách sửa*: Cập nhật toàn bộ lời gọi trong `services/pipeline/app.py` sang `.to_arrow_table()`.
4. **LiteLLM `/metrics/` trả HTTP 401 khi Prometheus scrape không có token**:
   - *Nguyên nhân gốc*: Bản `ghcr.io/berriai/litellm:main-stable` yêu cầu Bearer token cho `/metrics/` khi bật `master_key`.
   - *Cách sửa*: `scripts/init-env.py` xuất secret vào `.work/litellm_master_key` (đã gitignore, chmod 600) và mount vào Prometheus dùng `credentials_file` — không lưu bất kỳ secret nào trong `prometheus.yml`.
5. **`langfuse-web` bị crash `FATAL ERROR: Reached heap limit - JavaScript heap out of memory`**:
   - *Nguyên nhân gốc*: Node.js mặc định giới hạn V8 heap ~700 MB khi `mem_limit: 1400m`.
   - *Cách sửa*: Tăng `mem_limit: 2g` và thêm `NODE_OPTIONS="--max-old-space-size=1536"` cho `langfuse-web`.
6. **OpenRouter báo 404 với `claude-3.5-haiku` và 403 `Key limit exceeded ($0.00)`**:
   - *Nguyên nhân gốc*: Model cũ ngừng phục vụ và key OpenRouter chưa mở hạn mức.
   - *Cách sửa*: Cấu hình hỗ trợ linh hoạt mọi provider qua `.llm.env` và chuyển mặc định sang Google AI Studio `gemini/gemini-3.5-flash-lite` (500 RPD).

---

## 10. Hạn chế chưa làm / chưa kiểm chứng

- Chưa kiểm chứng **gVisor `runsc`** thật do chạy trên Windows 10 + Docker Desktop (đã thay bằng `runc` cứng hóa đầy đủ).
- Chưa thực hiện phần cộng **nối trace bằng W3C `traceparent`** giữa `agent-api` và LiteLLM, chưa chạy profile Qwen cục bộ hay kịch bản chaos/load test quy mô lớn.
- Chưa chụp ảnh màn hình UI Grafana/Langfuse thủ công bằng trình duyệt (toàn bộ dữ liệu dashboard 14 panel, 10/10 targets, alert drill và trace Langfuse đã được xác minh tự động qua API và lưu log trong `evidence/cp6-obs.txt`).

---

## 11. Đóng góp thành viên (khớp lịch sử git)

Thực hiện cá nhân (1 người): **Khuất Tiến Minh (`Minhktm02`, MSSV `2A202603616`)** đảm nhiệm toàn bộ các chặng với nhánh tách biệt và merge `--no-ff` vào `main`:
- `feat/cp0-setup`: thiết lập `TEAM.md`, `.gitignore`, `.env.example`, `.llm.env.example`, `Makefile`, `scripts/init-env.py`, `scripts/wait-ready.py`, `scripts/download-models.py`.
- `feat/cp1-core`: Postgres+pgvector, RustFS S3, Qdrant, `vllm-embedding` ONNX 384-dim, LiteLLM, `verify-cp1.py`.
- `feat/cp2-cdc`: bộ sinh dữ liệu xác định, Kafka KRaft, Debezium Connect, `register_cdc.py`, `seed-db.py`, `verify-cp2.py`.
- `feat/cp3-lakehouse`: `services/pipeline`, 20 SQL data contracts, OpenLineage, 2 Airflow DAGs, `verify-cp3.py`.
- `feat/cp4-mcp-a2a`: `shared/auth.py`, 3 MCP servers, A2A `research-agent`, LiteLLM `/mcp`, `verify-cp4.py`.
- `feat/cp5-agent-sandbox`: `sandbox-runner`, `agent-api` (LangGraph + Postgres checkpointer + HITL), `tests/run_acceptance.py`.
- `feat/cp6-observability`: Prometheus 10 targets + SLO rules, Grafana 14-panel dashboard, Langfuse v3 stack, `verify-cp6.py`.
- `feat/cp7-integration-submission`: `bootstrap-all.py`, 3x acceptance evidence, `README.md`, `submission/REPORT.md`.
