# Capstone Day 28 - Makefile (tên mục tiêu bắt buộc theo docs/SERVICES.md)
# Chạy được trên Linux/macOS và Windows (Git Bash hoặc PowerShell có make + python).

ifeq ($(OS),Windows_NT)
PYTHON ?= python
else
PYTHON ?= python3
endif

COMPOSE := docker compose -p vin-day28

.PHONY: help doctor init-env pull check-secrets evidence-cp0 evidence-cp1 evidence-cp2 evidence-cp3 evidence-cp4 evidence-cp5 evidence-cp6 data models up bootstrap test verify stop status

help:
	@echo "CP0: make doctor | init-env | pull | check-secrets | evidence-cp0"
	@echo "Bắt buộc: make models | up | test | verify | stop | status"

## ---- CP0: chuẩn bị ----
doctor:            ## kiểm tra máy, Docker, gitignore, .llm.env
	$(PYTHON) scripts/doctor.py --images

init-env:          ## sinh .env (secret ngẫu nhiên) và khung .llm.env; chạy lại an toàn
	$(PYTHON) scripts/init_env.py

pull:              ## kéo trước image ghim phiên bản (~8 GiB lần đầu)
	$(PYTHON) scripts/pull_images.py

check-secrets:     ## quét bí mật trong file git theo dõi
	$(PYTHON) scripts/scan_secrets.py

evidence-cp0:      ## ghi bằng chứng CP0 vào evidence/cp0-setup.txt
	$(PYTHON) scripts/doctor.py --images > evidence/cp0-setup.txt; \
	$(PYTHON) scripts/scan_secrets.py >> evidence/cp0-setup.txt; \
	echo "đã ghi evidence/cp0-setup.txt"

## ---- Mục tiêu bắt buộc (sẽ hiện thực ở các chặng sau) ----
models:            ## tải mô hình embedding vào ./models (một lần)
	$(PYTHON) scripts/models.py

up:                ## dựng toàn bộ hệ, chờ sẵn sàng, bootstrap; idempotent
	$(PYTHON) scripts/up.py

bootstrap:         ## chỉ chạy lại bước khởi tạo (bucket, virtual key)
	$(PYTHON) scripts/bootstrap.py

test:              ## bộ chấp nhận 10 case (tests/ACCEPTANCE.md), gọi /chat thật; thoát 1 nếu rớt
	$(PYTHON) scripts/acceptance.py

verify:            ## kiểm từng chặng đã làm
	$(PYTHON) scripts/verify_cp1.py && $(PYTHON) scripts/verify_cp2.py && $(PYTHON) scripts/verify_cp3.py && $(PYTHON) scripts/verify_cp4.py && $(PYTHON) scripts/verify_cp5.py && $(PYTHON) scripts/verify_cp6.py && $(PYTHON) scripts/verify_cp7.py

data:              ## sinh lại file dữ liệu mẫu (không nạp); seed lấy từ DATA_SEED
	$(PYTHON) scripts/datagen.py --seed $(or $(DATA_SEED),28)

evidence-cp1:      ## ghi bằng chứng CP1 vào evidence/cp1-core.txt
	$(PYTHON) scripts/verify_cp1.py > evidence/cp1-core.txt; \
	$(COMPOSE) ps --format "table {{.Service}}\t{{.Status}}\t{{.Ports}}" >> evidence/cp1-core.txt; \
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}" >> evidence/cp1-core.txt; \
	echo "đã ghi evidence/cp1-core.txt"

evidence-cp2:      ## ghi bằng chứng CP2 vào evidence/cp2-cdc.txt
	$(PYTHON) scripts/verify_cp2.py > evidence/cp2-cdc.txt
	$(PYTHON) scripts/cdc_sample.py >> evidence/cp2-cdc.txt
	@echo "đã ghi evidence/cp2-cdc.txt"

evidence-cp3:      ## ghi bằng chứng CP3 vào evidence/cp3-lakehouse.txt (mất ~5-8 phút, đi qua Airflow thật)
	$(PYTHON) scripts/verify_cp3.py > evidence/cp3-lakehouse.txt
	@echo "đã ghi evidence/cp3-lakehouse.txt"

evidence-cp4:      ## ghi bằng chứng CP4 (JWT, MCP, LiteLLM /mcp, A2A) vào evidence/cp4-mcp-a2a.txt
	$(PYTHON) scripts/verify_cp4.py > evidence/cp4-mcp-a2a.txt
	@echo "đã ghi evidence/cp4-mcp-a2a.txt"

evidence-cp5:      ## ghi bằng chứng CP5 (agent-api, sandbox, 10 case) vào evidence/cp5-agent.txt
	$(PYTHON) scripts/verify_cp5.py > evidence/cp5-agent.txt
	$(PYTHON) scripts/acceptance.py >> evidence/cp5-agent.txt
	@echo "đã ghi evidence/cp5-agent.txt"

evidence-cp6:      ## ghi bằng chứng CP6 (Prometheus, SLO, Grafana, Langfuse, alert khi tắt pipeline) vào evidence/cp6-observability.txt
	$(PYTHON) scripts/verify_cp6.py > evidence/cp6-observability.txt
	@echo "đã ghi evidence/cp6-observability.txt"

stop:
	$(COMPOSE) stop

status:
	$(COMPOSE) ps -a
