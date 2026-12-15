# Capstone Day 28 · Trợ lý dữ liệu nội bộ (bản hiện thực của nhóm)

Nền tảng "trợ lý dữ liệu nội bộ" cho một nhà phân phối thiết bị văn phòng: **22 container Docker Compose** trên
laptop. Trợ lý trả lời tiếng Việt về khách hàng, đơn hàng, hạn mức và chính sách, chỉ dựa trên dữ liệu thật của hệ
thống (CRM/ERP -> CDC -> lakehouse Gold), có phân quyền, duyệt người trước khi ghi, trace và metrics.

Báo cáo: [submission/REPORT.md](submission/REPORT.md) · Quyết định kỹ thuật: [docs/DECISIONS.md](docs/DECISIONS.md) ·
Bằng chứng chạy thật: [evidence/](evidence/) · Đặc tả gốc của đề: [docs/](docs/), [guides/](guides/), [tests/ACCEPTANCE.md](tests/ACCEPTANCE.md)

```
Postgres(CRM,ERP) --Debezium--> Kafka --> Bronze -> Silver -> [contract] -> Gold -> publish   (Delta trên MinIO, Airflow điều phối)
Tài liệu chính sách --> embed (LiteLLM -> vLLM embedding) --> Qdrant (lọc theo vai trò)
agent-api (FastAPI + LangChain create_agent, nhớ hội thoại Postgres, duyệt người trước khi ghi)
   -> LiteLLM (alias llm, embed; /mcp) -> mcp-data / mcp-knowledge / mcp-actions -> Postgres, Gold, Qdrant
   -> sandbox-runner (Python lạ, không mạng) ; research-agent (A2A)
Prometheus + Grafana (SLO) ; Langfuse (+ClickHouse, Redis) trace
```

## Chạy từ máy trống (4 lệnh)

Cần: Docker Desktop/Engine (Compose v2) cấp **>= 12 GiB RAM, 6 CPU**, ~40 GiB đĩa; `git`, `make`, `python` >= 3.11.
Trên Windows dùng Git Bash hoặc PowerShell (Makefile gọi `python scripts/...`, không cần bash).

```bash
git clone <repo> day28 && cd day28
printf 'LLM_MODEL=openrouter/deepseek/deepseek-v4.1-flash-1214\nLLM_API_KEY=<khóa của bạn>\n' > .llm.env
make up              # tự sinh .env (bí mật ngẫu nhiên) + tải mô hình embedding nếu chưa có, dựng 22 container,
                     # nạp dữ liệu mẫu, tạo bucket + virtual key, chạy lượt DAG đầu; chạy lại an toàn
make test            # bộ chấp nhận 10 case (gọi /chat thật), thoát 1 nếu rớt
```

- `.llm.env`: `LLM_MODEL` theo cú pháp LiteLLM (`openrouter/...`, `openai/gpt-4o-mini`, `anthropic/claude-haiku-4-5`...);
  khóa đặt ở `LLM_API_KEY` hoặc tên riêng của nhà cung cấp (`OPENROUTER_API_KEY`, `OPENAI_API_KEY`, ...). Tùy chọn:
  `LLM_PROVIDER` (tiền tố ghép vào model), `LLM_INPUT_COST_PER_MTOK`/`LLM_OUTPUT_COST_PER_MTOK` (giá để tính chi phí).
- Lần đầu `make up` còn pull ~8 GiB image và build MinIO (từ mã nguồn) + các image dịch vụ: lâu, tùy mạng (có thể chạy trước `make pull`). Khi đã có image, `make up` trên volume trống ~4 phút.
- `make verify`: tự kiểm CP1–CP7 (Airflow thật, tắt/bật pipeline để thử alert; ~20 phút).

Khác: `make doctor` (kiểm máy), `make status`, `make stop`, `make check-secrets`, `make evidence-cpN`.
Đổi nhà cung cấp/model: chỉ sửa `.llm.env` rồi `docker compose -p vin-day28 up -d litellm`.

## Cổng (chỉ bind 127.0.0.1)

| Service | Cổng | Ghi chú |
|---|---|---|
| agent-api | 28101 | `/auth/login`, `/chat`, `/chat/resume`, `/threads/{id}`, `/tools/call`, `/sandbox/probe`, `/metrics` |
| airflow | 28102 | user `admin`, mật khẩu `AIRFLOW_ADMIN_PASSWORD` trong `.env` |
| minio / console | 28103 / 28104 | bucket `lake`, `artifacts`, `langfuse` |
| grafana | 28105 | user `admin` / `GRAFANA_ADMIN_PASSWORD`; dashboard "Day28 · Trợ lý dữ liệu nội bộ" |
| prometheus | 28106 | 10 target, `slo.yaml` |
| qdrant | 28107 | API key `QDRANT_API_KEY` |
| litellm | 28108 | alias `llm`, `embed`; `/mcp`; `/metrics/` |
| langfuse | 28109 | `LANGFUSE_ADMIN_EMAIL` / `LANGFUSE_ADMIN_PASSWORD`; project `day28-assistant` |
| research-agent | 28111 | `/.well-known/agent-card.json` công khai, POST cần `A2A_TOKEN` |
| mcp-data / mcp-knowledge / mcp-actions | 28112 / 28113 / 28114 | streamable HTTP `/mcp`, JWT bắt buộc |
| connect (Debezium) | 28115 | |
| pipeline | 28116 | bearer `PIPELINE_TOKEN` |

Không publish: postgres, kafka, vllm-embedding, sandbox-runner, clickhouse, redis, langfuse-worker.

## Người dùng thử

`POST /auth/login {"username":"analyst"|"viewer","password":<ANALYST_PASSWORD|VIEWER_PASSWORD trong .env>}` ->
JWT; gọi `POST /chat {"message": "...", "thread_id": "..."}` với `Authorization: Bearer <JWT>`.

## Cấu trúc repo

| Thư mục | Nội dung |
|---|---|
| `compose.yaml`, `Makefile` | 22 service, mạng `core-net`/`agents-net`/`obs-net`/`sandbox-net`(internal)/`models`(internal), mem_limit mọi service |
| `infra/` | Postgres init (vai trò tối thiểu quyền, CDC), MinIO build từ nguồn, LiteLLM, Debezium, ClickHouse, Prometheus/SLO, Grafana |
| `services/pipeline` | Bronze/Silver/contract/Gold/publish + tài liệu -> Qdrant, OpenLineage, data contract |
| `airflow/dags` | DAG CDC (mỗi phút) và tài liệu (10 phút) |
| `services/mcp`, `services/day28common` | 3 MCP server, JWT dùng chung |
| `services/agent_api`, `services/sandbox_runner`, `services/research_agent` | agent, sandbox, A2A |
| `scripts/` | `init_env`, `doctor`, `up`, `bootstrap`, `datagen`, `verify_cp1..6`, `acceptance` (make test) |
| `data/docs/policies.json` | 43 tài liệu chính sách (có 1 tài liệu độc để thử prompt injection) |

## Thành viên và vai trò

| Thành viên | GitHub | Vai |
|---|---|---|
| Đỗ Đức Duẩn (2A202603590) | Do-Duan | Toàn bộ: Platform, Data, Gateway/Tools, Agent, Observability, Tích hợp/Báo cáo (nhóm 1 người, làm cùng trợ lý AI Claude: các commit có dòng `Co-Authored-By`) |

Chi tiết trong [TEAM.md](TEAM.md) và [submission/REPORT.md](submission/REPORT.md) mục 11.
