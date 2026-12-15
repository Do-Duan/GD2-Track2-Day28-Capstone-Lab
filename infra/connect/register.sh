#!/bin/bash
# Đăng ký connector Debezium (PUT /connectors/<name>/config: tạo mới hoặc cập nhật, idempotent),
# rồi chờ connector + task RUNNING. Thoát 0 khi xong, khác 0 nếu lỗi.
set -euo pipefail
CONNECT=${CONNECT_URL:-http://connect:8083}
NAME=day28-cdc

for i in $(seq 1 60); do
  curl -fsS "$CONNECT/connectors" >/dev/null 2>&1 && break
  echo "chờ Kafka Connect ($i)"; sleep 2
done

code=$(curl -sS -o /tmp/resp.json -w '%{http_code}' -X PUT -H 'Content-Type: application/json' \
  --data @/infra/day28-cdc.json "$CONNECT/connectors/$NAME/config")
echo "PUT $NAME/config -> HTTP $code"
if [ "$code" != "200" ] && [ "$code" != "201" ]; then cat /tmp/resp.json; exit 1; fi

for i in $(seq 1 60); do
  status=$(curl -fsS "$CONNECT/connectors/$NAME/status" || true)
  if echo "$status" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"' && echo "$status" | grep -q '"connector":{"state":"RUNNING"'; then
    echo "connector $NAME RUNNING"; exit 0
  fi
  if echo "$status" | grep -q '"state":"FAILED"'; then echo "$status"; exit 1; fi
  sleep 2
done
echo "hết thời gian chờ connector RUNNING: $status"; exit 1
