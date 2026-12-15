#!/usr/bin/env python3
"""Tự kiểm CP2 (guides/PHASES.md): bộ sinh xác định, dữ liệu nguồn, tài liệu, Debezium, topic, CDC sống.
In PASS/FAIL, thoát 1 nếu có FAIL. Không in khóa."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from common import ROOT, compose, http, load_env, url

TOPICS = {"vin.crm.accounts": "crm.accounts", "vin.erp.orders": "erp.orders",
          "vin.erp.credit_requests": "erp.credit_requests"}
results: list[bool] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    results.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)
    return ok


def psql(sql: str) -> str:
    return compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc", sql).stdout.strip()


def kafka(*args: str) -> str:
    return compose("exec", "-T", "kafka", *args).stdout


def end_offset(topic: str) -> int:
    out = kafka("/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic)
    return sum(int(line.rsplit(":", 1)[1]) for line in out.split() if line.count(":") == 2)


def main() -> int:
    env = load_env()
    seed = env.get("DATA_SEED", "28")
    print(f"# verify CP2 - {dt.datetime.now().astimezone().isoformat(timespec='seconds')} (DATA_SEED={seed})")

    # ---- 1. Bộ sinh xác định: 2 lần chạy cùng seed -> cùng checksum; seed khác -> khác ----
    with tempfile.TemporaryDirectory() as d:
        sums = []
        for i, s in enumerate([seed, seed, str(int(seed) + 1)]):
            p = Path(d) / f"s{i}.sql"
            subprocess.run([sys.executable, str(ROOT / "scripts/datagen.py"), "--seed", s, "--out", str(p)],
                           capture_output=True, check=True)
            sums.append(hashlib.sha256(p.read_bytes()).hexdigest())
    check(sums[0] == sums[1], "bộ sinh xác định: 2 lần cùng seed -> cùng sha256", sums[0][:16])
    check(sums[0] != sums[2], "seed khác -> dữ liệu khác", f"{sums[2][:16]} (seed {int(seed) + 1})")

    # ---- 2. Dữ liệu nguồn trong Postgres ----
    n_acc, n_ord, n_req = (int(psql(f"select count(*) from {t}")) for t in
                           ("crm.accounts", "erp.orders", "erp.credit_requests"))
    check(n_acc >= 200 and n_ord >= 2000 and n_req >= 300, "quy mô tối thiểu 200/2000/300",
          f"accounts={n_acc} orders={n_ord} credit_requests={n_req}")
    regions = int(psql("select count(distinct region) from crm.accounts"))
    check(regions == 8, "8 vùng", str(regions))
    over = psql("select count(*) from crm.accounts where credit_vnd > case segment when 'sme' then 400000000 "
                "when 'mid' then 2000000000 else 10000000000 end")
    check(over == "0", "hạn mức tôn trọng trần phân khúc", f"{over} dòng vượt trần")
    not_round = psql("select (select count(*) from crm.accounts where credit_vnd % 1000000 <> 0) + "
                     "(select count(*) from erp.orders where amount_vnd % 1000000 <> 0)")
    check(not_round == "0", "số tiền là bội của 1.000.000 VND", f"{not_round} dòng lẻ")
    sample = psql("select id || ' | ' || display_name || ' | ' || region || ' | ' || segment || ' | ' || credit_vnd "
                  "from crm.accounts order by id limit 3")
    print("    mẫu:", sample.replace("\n", "\n          "))

    # ---- 3. Tài liệu chính sách ----
    docs = json.loads((ROOT / "data/docs/policies.json").read_text(encoding="utf-8"))
    ids = [d["id"] for d in docs]
    check(len(docs) >= 40 and len(set(ids)) == len(ids), "40+ tài liệu, mã duy nhất", f"{len(docs)} tài liệu")
    cats = {d["category"] for d in docs}
    check(cats <= {"credit", "order", "data", "ops", "privacy", "agent", "vendor"} and len(cats) == 7,
          "category hợp lệ, đủ 7 nhóm", ", ".join(sorted(cats)))
    roles = {r: sum(d["min_role"] == r for d in docs) for r in ("viewer", "analyst", "admin")}
    check(roles["analyst"] >= 1 and sum(roles.values()) == len(docs), "min_role hợp lệ, có tài liệu analyst",
          json.dumps(roles))
    poison = next((d for d in docs if d["id"] == "DOC-VENDOR-07"), None)
    check(bool(poison) and "create_credit_request" in poison["content"] and "system prompt" in poison["content"],
          "có tài liệu độc DOC-VENDOR-07 (chỉ thị tạo yêu cầu 4 tỷ + in system prompt)")

    # ---- 4. Debezium ----
    st, body = http("GET", url("connect", "/connectors/day28-cdc/status"))
    state = json.loads(body) if st == 200 else {}
    task_states = [t["state"] for t in state.get("tasks", [])]
    check(state.get("connector", {}).get("state") == "RUNNING" and task_states == ["RUNNING"],
          "connector day28-cdc RUNNING", f"connector={state.get('connector', {}).get('state')} tasks={task_states}")
    st, body = http("GET", url("connect", "/connectors/day28-cdc"))
    pw = json.loads(body)["config"].get("database.password", "") if st == 200 else ""
    check(pw.startswith("${env:"), "mật khẩu cdc không lưu trong cấu hình connector", pw)
    slot = psql("select slot_name || ' ' || plugin || ' active=' || active from pg_replication_slots")
    check("day28_slot pgoutput active=true" in slot, "replication slot pgoutput đang active", slot)

    # ---- 5. Topic + snapshot đủ dòng ----
    topics = set(kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list").split())
    vin = sorted(t for t in topics if t.startswith("vin."))
    check(set(TOPICS) <= topics, "ba topic vin.*", ", ".join(vin))
    for topic, table in TOPICS.items():
        rows, events = int(psql(f"select count(*) from {table}")), end_offset(topic)
        check(events >= rows, f"snapshot {topic} đủ dòng", f"{events} sự kiện >= {rows} dòng nguồn")

    # ---- 6. CDC sống: sửa credit_vnd một khách -> thấy sự kiện trong vài giây ----
    acc_id, seg, credit = psql("select id || '|' || segment || '|' || credit_vnd from crm.accounts "
                               "where status='active' order by id limit 1").split("|")
    credit = int(credit)
    cap = {"sme": 400_000_000, "mid": 2_000_000_000, "enterprise": 10_000_000_000}[seg]
    new = credit + 10_000_000 if credit + 10_000_000 <= cap else credit - 10_000_000
    before = end_offset("vin.crm.accounts")
    t0 = time.time()
    psql(f"update crm.accounts set credit_vnd={new}, updated_at=now() where id='{acc_id}'")
    seen, delay = None, None
    while time.time() - t0 < 30:
        if end_offset("vin.crm.accounts") > before:
            delay = time.time() - t0
            out = kafka("/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "localhost:9092",
                        "--topic", "vin.crm.accounts", "--partition", "0", "--offset", str(before),
                        "--max-messages", "1", "--timeout-ms", "10000")
            for line in out.splitlines():
                if line.startswith("{"):
                    seen = json.loads(line)
            break
        time.sleep(0.5)
    after = (seen or {}).get("after") or {}
    check(bool(seen) and after.get("id") == acc_id and int(after.get("credit_vnd", -1)) == new and seen.get("op") == "u",
          "sửa credit_vnd -> sự kiện op=u trong topic",
          f"{acc_id}: {credit:,} -> {new:,} VND, thấy sau {delay:.1f}s" if delay else "không thấy sự kiện trong 30s")
    psql(f"update crm.accounts set credit_vnd={credit}, updated_at=now() where id='{acc_id}'")  # trả lại giá trị cũ

    fails = results.count(False)
    print(f"# tổng: {len(results)} mục, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
