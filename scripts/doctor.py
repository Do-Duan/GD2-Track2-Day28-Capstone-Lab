#!/usr/bin/env python3
"""Kiểm tra máy trước khi làm capstone (CP0). In bảng PASS/WARN/FAIL, thoát 1 nếu có FAIL.

Không in giá trị bí mật. Dùng: python scripts/doctor.py [--images]
  --images : kiểm thêm image trong scripts/images.txt đã được kéo về chưa.
"""
from __future__ import annotations

import datetime as dt
import json
import platform
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MIN_DOCKER_MEM_GIB = 12
MIN_DOCKER_CPUS = 6
MIN_DISK_GIB = 40
SECRET_FILES = [".env", ".llm.env"]

results: list[tuple[str, str, str]] = []


def add(status: str, item: str, detail: str) -> None:
    results.append((status, item, detail))


def run(cmd: list[str]) -> tuple[int, str]:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60)
        return p.returncode, (p.stdout + p.stderr).strip()
    except (OSError, subprocess.TimeoutExpired) as e:
        return 1, str(e)


def first_line(s: str) -> str:
    return s.splitlines()[0] if s else ""


def check_tools() -> None:
    for tool, args in [("git", ["--version"]), ("make", ["--version"]), ("curl", ["--version"]),
                       ("jq", ["--version"]), ("docker", ["--version"])]:
        path = shutil.which(tool)
        if not path:
            add("FAIL", tool, "không có trong PATH")
            continue
        _, out = run([tool, *args])
        add("PASS", tool, first_line(out))
    v = sys.version_info
    add("PASS" if v >= (3, 11) else "FAIL", "python", f"{v.major}.{v.minor}.{v.micro} (cần >= 3.11)")


def check_docker() -> None:
    code, out = run(["docker", "compose", "version"])
    add("PASS" if code == 0 else "FAIL", "docker compose v2", first_line(out))
    code, out = run(["docker", "info", "--format", "{{json .}}"])
    if code != 0:
        add("FAIL", "docker daemon", "không kết nối được (Docker Desktop đã chạy chưa?)")
        return
    info = json.loads(out.splitlines()[-1])
    mem = info.get("MemTotal", 0) / 1024**3
    cpus = info.get("NCPU", 0)
    add("PASS", "docker daemon", f"{info.get('ServerVersion')} {info.get('OSType')}/{info.get('Architecture')}")
    add("PASS" if mem >= MIN_DOCKER_MEM_GIB - 0.5 else "FAIL", "RAM cấp cho Docker",
        f"{mem:.1f} GiB (cần >= {MIN_DOCKER_MEM_GIB})")
    add("PASS" if cpus >= MIN_DOCKER_CPUS else "FAIL", "CPU cấp cho Docker", f"{cpus} (cần >= {MIN_DOCKER_CPUS})")
    runtimes = sorted((info.get("Runtimes") or {}).keys())
    add("PASS" if "runsc" in runtimes else "WARN", "gVisor (runsc)",
        "có" if "runsc" in runtimes else f"không có ({', '.join(runtimes)}) -> sandbox dùng runc cứng hóa, ghi vào báo cáo")
    code, out = run(["docker", "run", "--rm", "hello-world"])
    add("PASS" if code == 0 and "Hello from Docker" in out else "FAIL", "docker run hello-world",
        "OK" if code == 0 else first_line(out))


def check_disk() -> None:
    """Yêu cầu 40 GiB trống tính cho máy CHƯA kéo image: cộng lại dung lượng image dự án đã kéo."""
    free = shutil.disk_usage(ROOT).free / 1024**3
    pulled = 0.0
    for img in image_list():
        code, out = run(["docker", "image", "inspect", "--format", "{{.Size}}", img])
        if code == 0 and out.strip().isdigit():
            pulled += int(out.strip()) / 1024**3
    total = free + pulled
    add("PASS" if total >= MIN_DISK_GIB else "FAIL", "đĩa trống",
        f"{free:.0f} GiB trống + {pulled:.0f} GiB image dự án đã kéo = {total:.0f} GiB (cần >= {MIN_DISK_GIB})")


def image_list() -> list[str]:
    return [l.strip() for l in (ROOT / "scripts/images.txt").read_text(encoding="utf-8").splitlines()
            if l.strip() and not l.startswith("#")]


def check_secrets() -> None:
    for f in SECRET_FILES:
        code, _ = run(["git", "-C", str(ROOT), "check-ignore", "-q", f])
        add("PASS" if code == 0 else "FAIL", f"gitignore {f}", "bị ignore" if code == 0 else "KHÔNG bị ignore")
    code, out = run(["git", "-C", str(ROOT), "ls-files"])
    leaked = [p for p in out.splitlines() if p.endswith(".env") or p.startswith(".env.") and p != ".env.example"]
    add("PASS" if not leaked else "FAIL", "không có file .env trong git", ", ".join(leaked) or "sạch")

    env = ROOT / ".env"
    add("PASS" if env.exists() else "FAIL", ".env", "đã sinh" if env.exists() else "chưa có -> make init-env")

    llm = ROOT / ".llm.env"
    if not llm.exists():
        add("FAIL", ".llm.env", "chưa có -> make init-env rồi điền key")
        return
    kv = {}
    for line in llm.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            kv[k.strip()] = v.strip()
    has_key = any(v for k, v in kv.items() if k.endswith("_API_KEY"))
    model = kv.get("LLM_MODEL", "")
    add("PASS" if has_key else "FAIL", ".llm.env API key", "đã điền (ẩn)" if has_key else "TRỐNG")
    add("PASS" if model else "FAIL", ".llm.env LLM_MODEL", model or "TRỐNG")


def check_images() -> None:
    images = image_list()
    missing = [img for img in images if run(["docker", "image", "inspect", img])[0] != 0]
    add("PASS" if not missing else "WARN", "image đã kéo", f"{len(images) - len(missing)}/{len(images)}"
        + (f"; thiếu: {', '.join(missing)} -> make pull" if missing else ""))


def main() -> int:
    print(f"# doctor CP0 - {dt.datetime.now().astimezone().isoformat(timespec='seconds')}")
    print(f"# host: {platform.system()} {platform.release()} {platform.machine()}")
    check_tools()
    check_docker()
    check_disk()
    check_secrets()
    if "--images" in sys.argv:
        check_images()
    w = max(len(r[1]) for r in results)
    for status, item, detail in results:
        print(f"[{status:4}] {item:<{w}}  {detail}")
    fails = sum(1 for r in results if r[0] == "FAIL")
    warns = sum(1 for r in results if r[0] == "WARN")
    print(f"# tổng: {len(results)} mục, {fails} FAIL, {warns} WARN")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
