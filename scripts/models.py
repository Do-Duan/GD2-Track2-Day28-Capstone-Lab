#!/usr/bin/env python3
"""`make models`: tải mô hình embedding 384 chiều vào ./models (một lần), dùng chính image vllm để khỏi cài gì trên host.

Sau bước này vllm-embedding chạy offline (HF_HUB_OFFLINE=1), mount ./models chỉ đọc.
"""
from __future__ import annotations

import subprocess
import sys

from common import ROOT

REPO = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
NAME = "paraphrase-multilingual-MiniLM-L12-v2"
IMAGE = "vllm/vllm-openai-cpu:v0.35.0"
PATTERNS = ["*.json", "*.safetensors", "*.txt", "*.model", "1_Pooling/*"]


def main() -> int:
    target = ROOT / "models" / NAME
    if (target / "model.safetensors").exists() and (target / "modules.json").exists():
        print(f"đã có {target.relative_to(ROOT)} -> bỏ qua")
        return 0
    (ROOT / "models").mkdir(exist_ok=True)
    code = (
        "from huggingface_hub import snapshot_download;"
        f"p=snapshot_download({REPO!r}, local_dir='/models/{NAME}', allow_patterns={PATTERNS!r});"
        "print('tải xong', p)"
    )
    cmd = ["docker", "run", "--rm", "-v", f"{ROOT / 'models'}:/models", "--entrypoint", "python3", IMAGE, "-c", code]
    print(f"tải {REPO} -> models/{NAME}")
    return subprocess.run(cmd).returncode


if __name__ == "__main__":
    sys.exit(main())
