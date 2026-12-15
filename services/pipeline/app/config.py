"""Cấu hình pipeline: chỉ đọc từ biến môi trường (không có bí mật trong code/image)."""
import os

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]
LAKE_BUCKET = "lake"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
# topic Debezium -> bảng Silver, tiền tố mã hợp lệ
TOPICS = {
    "vin.crm.accounts": ("accounts", "C"),
    "vin.erp.orders": ("orders", "O"),
    "vin.erp.credit_requests": ("credit_requests", "R"),
}

PG_DSN = (f"host={os.environ.get('PG_HOST', 'postgres')} port=5432 dbname=capstone user=ingest "
          f"password={os.environ['INGEST_DB_PASSWORD']} connect_timeout=10")

PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_KEY = os.environ["LITELLM_KEY_PIPELINE"]
EMBED_MODEL = "embed"
EMBED_DIM = 384

QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
QDRANT_COLLECTION = "docs"

DOCS_DIR = os.environ.get("DOCS_DIR", "/data/docs")
CONTRACT_FILE = os.environ.get("CONTRACT_FILE", "/app/contracts/day28.yaml")

ROLE_LEVEL = {"viewer": 1, "analyst": 2, "admin": 3}
