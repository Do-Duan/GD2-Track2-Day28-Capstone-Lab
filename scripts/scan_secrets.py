#!/usr/bin/env python3
"""Quét file được git theo dõi (và sắp commit) tìm dấu hiệu bí mật. Thoát 1 nếu thấy.

Tương đương lệnh grep trong SUBMISSION.md, cộng thêm vài mẫu khóa phổ biến. Chỉ in vị trí, không in giá trị.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PATTERNS = {
    "openrouter key": re.compile(r"sk-o[r]-[A-Za-z0-9-]{10,}"),  # [r]: chính file này không khớp lệnh grep của SUBMISSION.md
    "openai/anthropic key": re.compile(r"sk-(?:proj-|ant-)?[A-Za-z0-9_-]{20,}"),
    "private key": re.compile(r"BEGIN (?:RSA |EC |OPENSSH )?PRIVATE"),
    "password literal": re.compile(r"password\s*=\s*['\"][^$'\"{][^'\"]*['\"]", re.I),
    "aws key": re.compile(r"AKIA[0-9A-Z]{16}"),
}
SKIP = {"scripts/scan_secrets.py"}


def main() -> int:
    files = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-co", "--exclude-standard"],
                           capture_output=True, text=True).stdout.splitlines()
    hits = 0
    for rel in files:
        if rel in SKIP:
            continue
        p = ROOT / rel
        try:
            text = p.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        for n, line in enumerate(text.splitlines(), 1):
            for name, rx in PATTERNS.items():
                if rx.search(line):
                    print(f"{rel}:{n}: {name}")
                    hits += 1
    print(f"# scan_secrets: {len(files)} file, {hits} nghi vấn")
    return 1 if hits else 0


if __name__ == "__main__":
    sys.exit(main())
