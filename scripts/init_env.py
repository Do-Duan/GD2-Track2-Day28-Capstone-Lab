#!/usr/bin/env python3
"""Sinh file bí mật cục bộ cho Capstone Day 28 (CP0).

- `.env`     : mọi biến bí mật liệt kê trong `.env.example`, giá trị ngẫu nhiên 32 ký tự hex.
- `.llm.env` : khung cho API key mô hình của nhóm (người dùng tự điền, script KHÔNG sinh).

Idempotent: giá trị đã có trong `.env` được giữ nguyên, chỉ sinh biến còn thiếu/rỗng.
Không bao giờ in giá trị bí mật ra màn hình.
"""
from __future__ import annotations

import os
import secrets
import stat
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXAMPLE = ROOT / ".env.example"
ENV = ROOT / ".env"
LLM_ENV = ROOT / ".llm.env"

# Biến thuộc về .llm.env (do người dùng cung cấp), không sinh ngẫu nhiên vào .env
LLM_VARS = {"LLM_API_KEY", "LLM_MODEL"}

LLM_TEMPLATE = """\
# API key mô hình của NHÓM (không commit; chỉ LiteLLM đọc file này).
# Đặt LLM_MODEL theo cú pháp LiteLLM, ví dụ:
#   openrouter/anthropic/claude-haiku-4.5   (cần OPENROUTER_API_KEY)
#   anthropic/claude-haiku-4-5               (cần ANTHROPIC_API_KEY)
#   openai/gpt-4o-mini                       (cần OPENAI_API_KEY)
LLM_MODEL=
LLM_API_KEY=
# Tùy nhà cung cấp, LiteLLM đọc biến theo tên riêng; điền thêm dòng tương ứng:
# OPENROUTER_API_KEY=
# ANTHROPIC_API_KEY=
# OPENAI_API_KEY=
"""


def parse(path: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path.exists():
        return out
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip()
    return out


def example_keys() -> list[str]:
    keys = []
    for line in EXAMPLE.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            keys.append(s.split("=", 1)[0].strip())
    return keys


def restrict(path: Path) -> None:
    if os.name != "nt":
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)  # 600


def main() -> int:
    if not EXAMPLE.exists():
        print("thiếu .env.example", file=sys.stderr)
        return 1

    current = parse(ENV)
    created, kept = [], []
    lines = ["# Sinh bởi scripts/init_env.py - KHÔNG commit. Chạy lại an toàn (giữ giá trị cũ)."]
    for key in example_keys():
        if key in LLM_VARS:
            continue
        val = current.get(key, "")
        default = parse(EXAMPLE).get(key, "")
        if val:
            kept.append(key)
        elif default:  # biến không bí mật có giá trị mặc định trong .env.example (vd DATA_SEED)
            val = default
            created.append(key)
        else:
            val = secrets.token_hex(16)  # 32 ký tự >= 24 theo yêu cầu
            if key == "LITELLM_MASTER_KEY" or key.startswith("LITELLM_KEY_"):
                val = "sk-" + val  # LiteLLM yêu cầu khóa bắt đầu bằng sk-
            elif key == "LANGFUSE_ENCRYPTION_KEY":
                val = secrets.token_hex(32)  # Langfuse yêu cầu đúng 256 bit = 64 hex
            elif key == "LANGFUSE_PUBLIC_KEY":
                val = "pk-lf-" + val
            elif key == "LANGFUSE_SECRET_KEY":
                val = "sk-lf-" + val
            created.append(key)
        lines.append(f"{key}={val}")
    # giữ lại biến người dùng tự thêm vào .env
    extra = [k for k in current if k not in example_keys()]
    for k in extra:
        lines.append(f"{k}={current[k]}")

    ENV.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    restrict(ENV)
    print(f".env: sinh mới {len(created)} biến, giữ nguyên {len(kept)} biến, biến thêm {len(extra)}")
    if created:
        print("  sinh mới:", ", ".join(created))

    if not LLM_ENV.exists():
        LLM_ENV.write_text(LLM_TEMPLATE, encoding="utf-8", newline="\n")
        restrict(LLM_ENV)
        print(".llm.env: đã tạo khung -> hãy điền LLM_MODEL và API key của nhóm")
    else:
        llm = parse(LLM_ENV)
        has_model = bool(llm.get("LLM_MODEL"))
        has_key = any(v for k, v in llm.items() if k.endswith("_API_KEY"))
        print(f".llm.env: đã có (LLM_MODEL {'OK' if has_model else 'TRỐNG'}, API key {'OK' if has_key else 'TRỐNG'})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
