# Quyết định của nhóm (khác/bổ sung so với đặc tả)

Ghi lại để đưa vào mục 1–2 của `submission/REPORT.md`.

| Ngày | Chặng | Quyết định | Lý do |
|---|---|---|---|
| 2026-12-15 | CP0 | MinIO build từ mã nguồn (`infra/minio/Dockerfile`: `go install minio@RELEASE.2025-10-15T17-29-55Z`, `mc@RELEASE.2025-08-13T08-35-41Z`, chạy trên `debian:bookworm-slim`, user không phải root) | Repo `minio/minio` trên Docker Hub trả 404, `docker manifest inspect` bị từ chối với mọi tag. Vẫn giữ service `minio`, cổng 28103 (API) / 28104 (console), bucket `lake`, `artifacts`, `langfuse`. Lần `make up` đầu tiên mất thêm vài phút để build |
| 2026-12-15 | CP0 | Sandbox dùng `runc` cứng hóa, không dùng gVisor | Máy phát triển là Windows 11 + Docker Desktop (WSL2): không có runtime `runsc` |
| 2026-12-15 | CP0 | Mô hình LLM: `LLM_MODEL` đặt trong `.llm.env` (đang dùng DeepSeek) | Giảng viên đổi được nhà cung cấp/model bằng biến môi trường, không sửa code |
| 2026-12-15 | CP0 | Script tiện ích viết bằng Python thay vì bash | Thành viên dùng cả Windows lẫn Linux/macOS; `make` chỉ gọi `python scripts/...` |
| 2026-12-15 | CP1 | vllm-embedding đặt `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1` để giữ `--max-model-len 512` | vLLM suy ra giới hạn 128 từ `sentence_bert_config.json` (độ dài lúc huấn luyện) và từ chối 512; `config.json` có `max_position_embeddings=512`, mã hóa vị trí tuyệt đối nên 512 không vượt bảng vị trí. Chất lượng tốt nhất ở <= 128 token: pipeline sẽ cắt tài liệu thành đoạn ngắn trước khi embed |
| 2026-12-15 | CP2 | `confirmed_total_vnd` = tổng `amount_vnd` của đơn **confirmed + paid**; `confirmed_orders` đếm cùng tập đơn đó | Đơn paid là đơn đã xác nhận rồi được thanh toán; bỏ paid sẽ làm khách thanh toán tốt có doanh thu thấp. Ghi trong DOC-ORDER-01 và DOC-DATA-02 để agent trả lời nhất quán với Gold |
| 2026-12-15 | CP2 | Dữ liệu mẫu nạp trong `make up` **trước** khi khởi động Debezium, chỉ khi `crm.accounts` rỗng | Snapshot ban đầu của Debezium có đủ 200/2000/300 dòng (op=r); `make up` lần sau không nạp lại |
| 2026-12-15 | CP2 | Mật khẩu `cdc` truyền vào connector bằng `${env:CDC_PASSWORD}` (EnvVarConfigProvider) | Không lưu mật khẩu rõ trong topic `connect_configs` và trong `GET /connectors/...` |
| 2026-12-15 | CP2 | Topic Kafka giữ sự kiện vô thời hạn (`log.retention.ms=-1`), JSON không kèm schema | Pipeline đọc lại từ offset để replay/khôi phục; dung lượng nhỏ ở quy mô lab |
| 2026-12-15 | CP2 | Trần hạn mức phân khúc KHÔNG đặt thành CHECK ở Postgres | Để data contract ở Silver bắt được dòng vượt trần (case giảng viên tiêm vào) thay vì nguồn từ chối |
| 2026-12-15 | CP3 | Pipeline chỉ ghi phiên bản Delta mới khi nội dung đổi (so băm nội dung) | Replay/chạy lại không làm tăng `gold_version`; `gold_version` chỉ tăng khi dữ liệu thật đổi |
| 2026-12-15 | CP3 | Bước `bronze` trả thêm `pending` (offset Bronze hiện tại khác offset đã công bố); DAG chạy tiếp khi `changed` hoặc `pending` | Lượt bị contract chặn sẽ được thử lại mỗi phút cho tới khi nguồn sửa xong, không kẹt chờ sự kiện mới. Hệ nhàn rỗi vẫn dừng sớm ở bronze |
| 2026-12-15 | CP3 | Bước `gold`/`publish`/`docs_embed` tự kiểm báo cáo contract gần nhất đạt cho đúng phiên bản Silver (sai -> HTTP 409) | Gọi API trực tiếp cũng không công bố được Gold khi contract chưa đạt, không chỉ dựa vào thứ tự DAG |
| 2026-12-15 | CP3 | Offset Kafka đã xử lý lưu ở `lake/state/bronze_offsets.json`, lấy max với offset lớn nhất trong Bronze | Sự kiện sai envelope bị cách ly vẫn được tính là đã đọc; ghi Bronze xong mà chưa ghi state thì lần sau vẫn không trùng |
| 2026-12-15 | CP3 | Tài liệu cắt đoạn ~380 ký tự (title + đoạn) trước khi embed; payload có `role_level` (viewer 1, analyst 2, admin 3) | Mô hình embedding tốt nhất <= 128 token; lọc vai trò bằng `range lte` trong truy vấn Qdrant |
| 2026-12-15 | CP3 | Gold đọc qua API luôn ở phiên bản ĐÃ CÔNG BỐ trong manifest (`DeltaTable(version=...)`) | Câu trả lời của agent khớp `gold_version` nêu ra kể cả khi đang có lượt tính Gold mới |
| 2026-12-15 | CP3 | Thư viện bản mới nhất lúc làm: duckdb 2.0.1, deltalake 1.7.0, pyarrow 26 | DuckDB 2.0 bỏ `fetch_arrow_table()` -> dùng `to_arrow_table()` |
| 2026-12-15 | CP4 | `mcp==1.30.0` (FastMCP) và `a2a-sdk==0.3.26` thay vì bản 2.x/1.x mới nhất | mcp 2.x đổi FastMCP thành MCPServer và đổi API; a2a-sdk 1.x bỏ `a2a.server.apps`. Bản 1.x/0.3.x ổn định, tài liệu đầy đủ |
| 2026-12-15 | CP4 | JWT kiểm hai lớp ở mỗi MCP server: cổng ASGI cho mọi request `/mcp` (401) + từng tool verify lại và kiểm vai trò (403, đếm `day28_mcp_tool_denied_total`) | Đúng yêu cầu "mỗi server tự verify, không tin lẫn nhau"; token đọc từ header request MCP, không từ tham số tool |
| 2026-12-15 | CP4 | Tắt DNS-rebinding protection của MCP SDK | Request đến từ LiteLLM/agent với Host `mcp-xxx:8000`; cổng host chỉ bind 127.0.0.1 và mọi request phải có JWT nên rủi ro rebinding không áp dụng |
| 2026-12-15 | CP4 | Virtual key LiteLLM có `object_permission.mcp_servers`: chỉ `agent-api` được dùng 3 MCP server qua `/mcp` | Key khác (pipeline...) gọi `/mcp` không thấy công cụ nào. `make bootstrap` cập nhật quyền cho key đã có |
| 2026-12-15 | CP4 | `request_id = R-<2e9 + sha256(key) mod 7e9>` và `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` | Gửi lại cùng key trả cùng mã mà không cần đọc trước; dải số không trùng dữ liệu mẫu R-1000001..; cùng key khác khách/số tiền -> lỗi |
| 2026-12-15 | CP4 | Vai trò `research` lọc tài liệu như `viewer` (role_level 1) và chỉ được `describe_dataset` + tài liệu | Research agent không đọc CRM/ERP/Gold, không có công cụ ghi: tài liệu độc (DOC-VENDOR-07) không thể khiến nó tạo yêu cầu hạn mức |
