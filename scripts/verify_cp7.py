#!/usr/bin/env python3
"""Tự kiểm CP7 (tích hợp, bàn giao): 22 container, mem_limit, cổng 127.0.0.1, image ghim phiên bản,
không bí mật trong log container / trong git, lịch sử commit. Bộ chấp nhận chạy riêng bằng `make test`."""
from __future__ import annotations

import json
import re
import subprocess
import sys

from common import ROOT, compose, load_env

ENV = {**load_env(), **load_env(".llm.env")}
SECRETS = {k: v for k, v in ENV.items() if len(v) >= 12 and k not in {"LLM_MODEL", "LLM_PROVIDER",
                                                                       "LANGFUSE_ADMIN_EMAIL", "LANGFUSE_PUBLIC_KEY"}}
results: list[bool] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    results.append(bool(ok))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)
    return ok


def run(*args: str) -> str:
    return subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace", cwd=ROOT).stdout


def main() -> int:
    cfg = json.loads(compose("config", "--format", "json").stdout)
    services = cfg["services"]
    longrun = [n for n, sv in services.items() if sv.get("restart") != "no"]
    check(len(longrun) == 22, "compose: 22 service chạy lâu dài (+ register-cdc chạy một lần)",
          f"{len(longrun)} + một lần: {[n for n in services if n not in longrun]}")

    rows = [json.loads(line) for line in compose("ps", "-a", "--format", "json").stdout.splitlines() if line.strip()]
    state = {r["Service"]: (r["State"], r.get("Health", ""), r.get("ExitCode", 0)) for r in rows}
    bad = []
    for name, svc in services.items():
        st = state.get(name)
        if svc.get("restart") == "no":
            if not st or st[0] != "exited" or st[2] != 0:
                bad.append(f"{name}={st}")
        elif not st or st[0] != "running" or ("healthcheck" in svc and st[1] != "healthy"):
            bad.append(f"{name}={st}")
    running = sum(1 for s in state.values() if s[0] == "running")
    check(not bad, "22 container running (có healthcheck -> healthy) + register-cdc thoát 0",
          f"running={running}, lỗi={bad}")

    no_mem = [n for n, s in services.items() if not s.get("mem_limit")]
    check(not no_mem, "mọi service có mem_limit", f"thiếu={no_mem}")

    exposed = [(n, p.get("host_ip"), p.get("published")) for n, s in services.items() for p in s.get("ports", [])]
    check(exposed and all(ip == "127.0.0.1" for _, ip, _ in exposed), "mọi cổng publish chỉ bind 127.0.0.1",
          f"{len(exposed)} cổng: " + ", ".join(f"{n}:{p}" for n, _, p in exposed))

    images = sorted({s["image"] for s in services.values()})
    unpinned = [i for i in images if ":" not in i.split("/")[-1] or i.endswith(":latest")]
    check(not unpinned, "image ghim phiên bản (không :latest)", f"{len(images)} image")

    leaks = {}
    for name in services:
        out = compose("logs", "--no-color", name).stdout
        hit = [k for k, v in SECRETS.items() if v in out]
        if hit:
            leaks[name] = hit
    check(not leaks, "log của 22 container không chứa khóa/mật khẩu (.env, .llm.env)", f"lộ={leaks}")

    tracked = run("git", "ls-files").splitlines()
    bad_files = [f for f in tracked if re.search(r"(^|/)\.env$|\.llm\.env$|\.pem$|\.key$|(^|/)secrets/", f)]
    content_hits = []
    for f in tracked:
        p = ROOT / f
        if not p.is_file() or p.stat().st_size > 2_000_000:
            continue
        try:
            text = p.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        content_hits += [f"{f}:{k}" for k, v in SECRETS.items() if v in text]
    # mẫu ghép từ nhiều mảnh để chính file này không khớp; trừ SUBMISSION.md (nơi định nghĩa lệnh grep)
    grep = run("git", "grep", "-nIE", "sk-o" + r"r-|BEGIN (RSA|PRIVATE)|pass" + r"word\s*=\s*['\"][^$]", "--",
               ".", ":!SUBMISSION.md")
    check(not bad_files and not content_hits and not grep.strip(),
          "git không chứa file bí mật / giá trị khóa đang dùng / mẫu khóa (lệnh grep của SUBMISSION.md)",
          f"file={bad_files}, giá trị={content_hits}, grep={grep.strip()[:200]}")

    authors = run("git", "log", "--format=%an").splitlines()
    counts = {a: authors.count(a) for a in sorted(set(authors))}
    check(bool(authors), "lịch sử git nguyên vẹn", f"commit theo tác giả: {counts}")

    fails = results.count(False)
    print(f"# tổng: {len(results)} mục, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
