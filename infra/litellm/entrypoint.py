"""Entrypoint LiteLLM: dựng config từ template + biến môi trường, rồi exec litellm.

LLM_MODEL       : tên model theo cú pháp LiteLLM, ví dụ `openrouter/anthropic/claude-haiku-4.5`
                  hoặc chỉ `deepseek/...` kèm LLM_PROVIDER=openrouter (sẽ ghép thành `openrouter/deepseek/...`).
LLM_PROVIDER    : (tùy chọn) tiền tố nhà cung cấp.
LLM_INPUT_COST_PER_MTOK / LLM_OUTPUT_COST_PER_MTOK : (tùy chọn) giá USD/1M token để LiteLLM tính spend
                  khi model chưa có trong bảng giá nội bộ (xem TROUBLESHOOTING).
"""
import os
import re
import sys

TEMPLATE = "/app/day28/config.template.yaml"
OUT = "/tmp/litellm-config.yaml"


def main() -> None:
    model = os.environ.get("LLM_MODEL", "").strip()
    provider = os.environ.get("LLM_PROVIDER", "").strip().strip("/")
    if not model:
        sys.exit("LLM_MODEL trống: điền vào .llm.env")
    if provider and not model.startswith(provider + "/"):
        model = f"{provider}/{model}"
    os.environ["LLM_FULL_MODEL"] = model
    # LLM_API_KEY trống -> dùng biến khóa riêng của nhà cung cấp nếu có (OPENROUTER_API_KEY, OPENAI_API_KEY, ...)
    if not os.environ.get("LLM_API_KEY", "").strip():
        prov = model.split("/", 1)[0].upper().replace("-", "_")
        fallback = os.environ.get(f"{prov}_API_KEY", "").strip()
        if not fallback:
            sys.exit(f"thiếu khóa: đặt LLM_API_KEY (hoặc {prov}_API_KEY) trong .llm.env")
        os.environ["LLM_API_KEY"] = fallback
    # giá mặc định ~ hạng model nhỏ-rẻ; nên đặt đúng giá thật trong .llm.env
    inp = float(os.environ.get("LLM_INPUT_COST_PER_MTOK", "0.3"))
    out = float(os.environ.get("LLM_OUTPUT_COST_PER_MTOK", "1.2"))
    os.environ["LLM_INPUT_COST_PER_TOKEN"] = repr(inp / 1e6)
    os.environ["LLM_OUTPUT_COST_PER_TOKEN"] = repr(out / 1e6)

    text = open(TEMPLATE, encoding="utf-8").read()
    text = re.sub(r"\$\{([A-Z0-9_]+)\}", lambda m: os.environ[m.group(1)], text)
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"[entrypoint] alias llm -> {model}; alias embed -> vllm-embedding", flush=True)
    # giữ entrypoint gốc của image (chế độ proxy một tiến trình, tự chạy migration Prisma)
    args = ["/app/docker-entrypoint.sh", "--config", OUT, "--port", "4000", "--num_workers", "1"]
    os.execvp(args[0], args)


if __name__ == "__main__":
    main()
