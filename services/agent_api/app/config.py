"""Cấu hình agent-api: chỉ đọc từ biến môi trường (không có bí mật trong code/image)."""
import os

LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ["LITELLM_KEY_AGENT_API"]
MCP_GATEWAY_URL = f"{LITELLM_URL}/mcp/"
SANDBOX_URL = os.environ.get("SANDBOX_URL", "http://sandbox-runner:8000")
SANDBOX_TOKEN = os.environ["SANDBOX_TOKEN"]
A2A_URL = os.environ.get("RESEARCH_AGENT_URL", "http://research-agent:8000")
A2A_TOKEN = os.environ["A2A_TOKEN"]
AGENT_DB_DSN = (f"host={os.environ.get('PG_HOST', 'postgres')} dbname=agent user=agent_state "
                f"password={os.environ['AGENT_DB_PASSWORD']}")
USERS = {"analyst": ("analyst", os.environ["ANALYST_PASSWORD"]),
         "viewer": ("viewer", os.environ["VIEWER_PASSWORD"])}
MAX_TOKENS = int(os.environ.get("AGENT_MAX_TOKENS", "4000"))
TOOL_CACHE_TTL = 300
MCP_SERVERS = ("mcp_data", "mcp_knowledge", "mcp_actions")

# Ma trận quyền (docs/API-SPEC.md). Backend kiểm lớp 1; từng MCP server kiểm lại lớp 2.
STAFF = {"viewer", "analyst", "admin"}
ELEVATED = {"analyst", "admin"}
TOOL_ROLES = {
    "describe_dataset": STAFF | {"research"},
    "read_crm": STAFF,
    "read_erp": ELEVATED,
    "query_gold": STAFF,
    "get_lineage": STAFF,
    "search_documents": STAFF | {"research"},
    "get_document": STAFF | {"research"},
    "create_credit_request": ELEVATED,
    "run_python": STAFF,
    "ask_research_agent": ELEVATED,
}
