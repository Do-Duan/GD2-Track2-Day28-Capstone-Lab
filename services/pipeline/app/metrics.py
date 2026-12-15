"""Metrics Prometheus của pipeline (tên cố định theo docs/API-SPEC.md, thêm vài metric riêng)."""
from prometheus_client import Counter, Gauge, Histogram

STEPS = Counter("day28_pipeline_steps_total", "Số lần chạy từng bước pipeline", ["step", "outcome"])
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Phiên bản Gold (account_facts) đã công bố")
PUBLISHED_SECONDS = Gauge("day28_pipeline_published_seconds", "Unix time lần công bố Gold gần nhất")
CDC_DELAY = Gauge("day28_pipeline_cdc_delay_seconds", "Độ trễ từ commit nguồn tới lúc công bố Gold (lượt gần nhất)")
LAST_SUCCESS = Gauge("day28_pipeline_last_success_seconds", "Unix time lần chạy thành công gần nhất (nhịp tim)", ["step"])
STEP_SECONDS = Histogram("day28_pipeline_step_seconds", "Thời gian chạy từng bước", ["step"],
                         buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120))
CONTRACT_FAILURES = Counter("day28_pipeline_contract_failures_total", "Số kiểm tra contract vi phạm", ["suite", "check"])
QUARANTINED = Counter("day28_pipeline_quarantined_total", "Số bản ghi bị cách ly", ["stage"])
BRONZE_EVENTS = Counter("day28_pipeline_bronze_events_total", "Số sự kiện CDC ghi vào Bronze", ["topic"])
DOCS_EMBEDDED = Counter("day28_pipeline_docs_embedded_total", "Số đoạn tài liệu đã embed vào Qdrant")
