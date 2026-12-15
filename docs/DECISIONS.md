# Quyết định của nhóm (khác/bổ sung so với đặc tả)

Ghi lại để đưa vào mục 1–2 của `submission/REPORT.md`.

| Ngày | Chặng | Quyết định | Lý do |
|---|---|---|---|
| 2026-12-15 | CP0 | MinIO build từ mã nguồn (`infra/minio/Dockerfile`: `go install minio@RELEASE.2025-10-15T17-29-55Z`, `mc@RELEASE.2025-08-13T08-35-41Z`, chạy trên `debian:bookworm-slim`, user không phải root) | Repo `minio/minio` trên Docker Hub trả 404, `docker manifest inspect` bị từ chối với mọi tag. Vẫn giữ service `minio`, cổng 28103 (API) / 28104 (console), bucket `lake`, `artifacts`, `langfuse`. Lần `make up` đầu tiên mất thêm vài phút để build |
| 2026-12-15 | CP0 | Sandbox dùng `runc` cứng hóa, không dùng gVisor | Máy phát triển là Windows 11 + Docker Desktop (WSL2): không có runtime `runsc` |
| 2026-12-15 | CP0 | Mô hình LLM: `LLM_MODEL` đặt trong `.llm.env` (đang dùng DeepSeek) | Giảng viên đổi được nhà cung cấp/model bằng biến môi trường, không sửa code |
| 2026-12-15 | CP0 | Script tiện ích viết bằng Python thay vì bash | Thành viên dùng cả Windows lẫn Linux/macOS; `make` chỉ gọi `python scripts/...` |
| 2026-12-15 | CP1 | vllm-embedding đặt `VLLM_ALLOW_LONG_MAX_MODEL_LEN=1` để giữ `--max-model-len 512` | vLLM suy ra giới hạn 128 từ `sentence_bert_config.json` (độ dài lúc huấn luyện) và từ chối 512; `config.json` có `max_position_embeddings=512`, mã hóa vị trí tuyệt đối nên 512 không vượt bảng vị trí. Chất lượng tốt nhất ở <= 128 token: pipeline sẽ cắt tài liệu thành đoạn ngắn trước khi embed |
