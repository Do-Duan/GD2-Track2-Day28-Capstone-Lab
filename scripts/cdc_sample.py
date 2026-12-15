#!/usr/bin/env python3
"""In vài sự kiện CDC mẫu và trạng thái connector (phục vụ evidence CP2)."""
from __future__ import annotations

import json

from common import compose, http, url


def main() -> None:
    for topic in ("vin.crm.accounts", "vin.erp.orders"):
        out = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server",
                      "localhost:9092", "--topic", topic, "--partition", "0", "--offset", "0",
                      "--max-messages", "1", "--timeout-ms", "10000").stdout
        print(f"# sự kiện đầu tiên của {topic} (snapshot):")
        print("\n".join(line for line in out.splitlines() if line.startswith("{")))
    out = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server",
                  "localhost:9092", "--topic", "vin.crm.accounts", "--partition", "0", "--offset", "200",
                  "--max-messages", "2", "--timeout-ms", "10000").stdout
    print("# sự kiện cập nhật (op=u) do bước tự kiểm tạo ra:")
    for line in out.splitlines():
        if line.startswith("{"):
            e = json.loads(line)
            print(json.dumps({"op": e.get("op"), "before.credit_vnd": (e.get("before") or {}).get("credit_vnd"),
                              "after.credit_vnd": (e.get("after") or {}).get("credit_vnd"),
                              "id": (e.get("after") or {}).get("id"), "lsn": (e.get("source") or {}).get("lsn")},
                             ensure_ascii=False))
    st, body = http("GET", url("connect", "/connectors/day28-cdc/status"))
    print("# trạng thái connector:", body)


if __name__ == "__main__":
    main()
