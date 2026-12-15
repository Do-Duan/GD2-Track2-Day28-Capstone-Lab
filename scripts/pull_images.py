#!/usr/bin/env python3
"""Kéo trước các image trong scripts/images.txt (CP0). Bỏ qua image đã có. Thoát 1 nếu có image kéo lỗi."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    images = [l.strip() for l in (ROOT / "scripts/images.txt").read_text(encoding="utf-8").splitlines()
              if l.strip() and not l.startswith("#")]
    failed = []
    for i, img in enumerate(images, 1):
        have = subprocess.run(["docker", "image", "inspect", img], capture_output=True).returncode == 0
        if have:
            print(f"[{i}/{len(images)}] có sẵn  {img}", flush=True)
            continue
        print(f"[{i}/{len(images)}] kéo     {img}", flush=True)
        if subprocess.run(["docker", "pull", "-q", img]).returncode != 0:
            failed.append(img)
    if failed:
        print("LỖI kéo:", ", ".join(failed), file=sys.stderr)
        return 1
    print("xong: mọi image đã có")
    return 0


if __name__ == "__main__":
    sys.exit(main())
