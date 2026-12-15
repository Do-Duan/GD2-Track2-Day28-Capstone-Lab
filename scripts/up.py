#!/usr/bin/env python3
"""`make up`: dựng hệ idempotent, tự chờ sẵn sàng (không dùng `compose up --wait`, vì service chạy một lần
thoát mã 0 làm --wait treo), rồi chạy bootstrap. Gọi lại trên hệ đang chạy không làm hỏng gì.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time

from common import ROOT, compose, load_env

TIMEOUT_S = 900


def precheck() -> bool:
    """Máy trống (git clone + .llm.env): tự sinh .env và tải mô hình embedding, để `make up && make test` chạy được
    ngay. Cả hai bước idempotent; .llm.env (khóa mô hình) thì người chạy phải tự cung cấp."""
    if not (ROOT / ".llm.env").exists():
        print("thiếu .llm.env: tạo file với LLM_MODEL và LLM_API_KEY (xem README) rồi chạy lại")
        return False
    if subprocess.run([sys.executable, str(ROOT / "scripts" / "init_env.py")]).returncode != 0:
        return False
    if not (ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2" / "modules.json").exists():
        print("chưa có mô hình embedding: tải (make models) ...", flush=True)
        if subprocess.run([sys.executable, str(ROOT / "scripts" / "models.py")]).returncode != 0:
            return False
    return True


def states() -> list[dict]:
    r = compose("ps", "-a", "--format", "json")
    rows = []
    for line in r.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        data = json.loads(line)
        rows.extend(data if isinstance(data, list) else [data])
    return rows


def classify_services() -> None:
    cfg = json.loads(compose("config", "--format", "json").stdout)
    for name, svc in cfg["services"].items():
        if svc.get("healthcheck") and not svc["healthcheck"].get("disable"):
            HEALTHCHECKED.add(name)
        if svc.get("restart", "no") == "no":
            ONE_SHOT.add(name)


HEALTHCHECKED: set[str] = set()
ONE_SHOT: set[str] = set()   # restart: "no" -> phải chạy xong và thoát mã 0


def ready(row: dict) -> tuple[bool, bool]:
    """(sẵn sàng, hỏng hẳn). Service có healthcheck phải 'healthy'; service chạy một lần phải thoát mã 0."""
    state, health, code = row.get("State"), row.get("Health") or "", row.get("ExitCode", 0)
    if state == "exited":
        return code == 0 and row["Service"] not in HEALTHCHECKED, code != 0
    if state != "running" or row["Service"] in ONE_SHOT:
        return False, False
    if row["Service"] in HEALTHCHECKED:
        return health == "healthy", False
    return True, False


def wait() -> bool:
    start = time.time()
    last = ""
    while time.time() - start < TIMEOUT_S:
        rows = states()
        pending = [r["Service"] for r in rows if not ready(r)[0]]
        broken = [r["Service"] for r in rows if ready(r)[1]]
        if broken:
            print(f"service lỗi (thoát mã != 0): {', '.join(broken)}", flush=True)
            return False
        if rows and not pending:
            print(f"{len(rows)} container sẵn sàng sau {time.time() - start:.0f}s", flush=True)
            return True
        msg = f"chờ: {', '.join(sorted(pending))}"
        if msg != last:
            print(f"[{time.time() - start:4.0f}s] {msg}", flush=True)
            last = msg
        time.sleep(5)
    print("hết thời gian chờ")
    return False


def seed_source_data() -> bool:
    """Nạp dữ liệu mẫu xác định vào Postgres TRƯỚC khi Debezium chạy (để snapshot ban đầu có đủ dòng).
    Chỉ nạp khi crm.accounts rỗng -> gọi lại an toàn. Seed lấy từ DATA_SEED (mặc định 28)."""
    r = compose("up", "-d", "postgres", capture=False)
    if r.returncode != 0:
        return False
    for _ in range(60):
        rows = [x for x in states() if x["Service"] == "postgres"]
        if rows and ready(rows[0])[0]:
            break
        time.sleep(2)
    n = compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "capstone", "-tAc",
                "select count(*) from crm.accounts").stdout.strip()
    if n not in ("0", ""):
        print(f"dữ liệu nguồn đã có ({n} khách) -> không nạp lại", flush=True)
        return True
    seed = os.environ.get("DATA_SEED") or load_env().get("DATA_SEED") or "28"
    out = ROOT / "data" / "generated" / "seed.sql"
    if subprocess.run([sys.executable, str(ROOT / "scripts" / "datagen.py"), "--seed", seed, "--out", str(out)]).returncode:
        return False
    with open(out, "rb") as f:
        r = subprocess.run(["docker", "compose", "-p", "vin-day28", "--project-directory", str(ROOT), "exec", "-T",
                            "postgres", "psql", "-q", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "capstone"],
                           stdin=f, cwd=ROOT)
    print("nạp dữ liệu nguồn:", "OK" if r.returncode == 0 else "LỖI", flush=True)
    return r.returncode == 0


def main() -> int:
    if not precheck():
        return 1
    classify_services()
    if not seed_source_data():
        return 1
    r = compose("up", "-d", "--remove-orphans", capture=False)
    if r.returncode != 0:
        return r.returncode
    if not wait():
        compose("ps", "-a", capture=False)
        return 1
    return subprocess.run([sys.executable, str(ROOT / "scripts" / "bootstrap.py")]).returncode


if __name__ == "__main__":
    sys.exit(main())
