"""Chạy một MCP server theo biến MCP_SERVER=data|knowledge|actions (cùng image, khác lệnh)."""
import importlib
import os

import uvicorn

from .base import JWTGate

name = os.environ["MCP_SERVER"]
module = importlib.import_module(f"app.server_{name}")
app = JWTGate(module.mcp.streamable_http_app(), module.SERVER)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info", access_log=False)
