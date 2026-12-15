#!/usr/bin/env python3
"""`make up`: dựng hệ idempotent, tự chờ sẵn sàng (không dùng `compose up --wait`, vì service chạy một lần
thoát mã 0 làm --wait treo), rồi chạy bootstrap. Gọi lại trên hệ đang chạy không làm hỏng gì.
"""
from __future__ import annotations

import json
import subprocess
import sys
import time

from common import ROOT, compose

TIMEOUT_S = 900


def precheck() -> bool:
    ok = True
    for f in (".env", ".llm.env"):
        if not (ROOT / f).exists():
            print(f"thiếu {f}: chạy `make init-env` (và điền key vào .llm.env)")
            ok = False
    if not (ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2" / "modules.json").exists():
        print("thiếu mô hình embedding: chạy `make models`")
        ok = False
    return ok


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


def services_with_healthcheck() -> set[str]:
    cfg = json.loads(compose("config", "--format", "json").stdout)
    return {name for name, svc in cfg["services"].items()
            if svc.get("healthcheck") and not svc["healthcheck"].get("disable")}


HEALTHCHECKED: set[str] = set()


def ready(row: dict) -> tuple[bool, bool]:
    """(sẵn sàng, hỏng hẳn). Service có healthcheck phải 'healthy'; service chạy một lần phải thoát mã 0."""
    state, health, code = row.get("State"), row.get("Health") or "", row.get("ExitCode", 0)
    if state == "exited":
        return code == 0 and row["Service"] not in HEALTHCHECKED, code != 0
    if state != "running":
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


def main() -> int:
    if not precheck():
        return 1
    HEALTHCHECKED.update(services_with_healthcheck())
    r = compose("up", "-d", "--remove-orphans", capture=False)
    if r.returncode != 0:
        return r.returncode
    if not wait():
        compose("ps", "-a", capture=False)
        return 1
    return subprocess.run([sys.executable, str(ROOT / "scripts" / "bootstrap.py")]).returncode


if __name__ == "__main__":
    sys.exit(main())
