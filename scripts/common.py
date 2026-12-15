"""Tiện ích dùng chung cho script vận hành (chỉ thư viện chuẩn, chạy trên host)."""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROJECT = "vin-day28"
HOST = "127.0.0.1"
PORTS = {"agent-api": 28101, "airflow": 28102, "minio": 28103, "minio-console": 28104, "grafana": 28105,
         "prometheus": 28106, "qdrant": 28107, "litellm": 28108, "langfuse": 28109, "research-agent": 28111,
         "mcp-data": 28112, "mcp-knowledge": 28113, "mcp-actions": 28114, "connect": 28115, "pipeline": 28116}


def load_env(name: str = ".env") -> dict[str, str]:
    out: dict[str, str] = {}
    p = ROOT / name
    if not p.exists():
        return out
    for line in p.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            k, v = s.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def url(service: str, path: str = "") -> str:
    return f"http://{HOST}:{PORTS[service]}{path}"


def http(method: str, u: str, body=None, headers: dict | None = None, timeout: float = 30):
    """Trả (status, body_text). Không ném lỗi với mã HTTP != 2xx."""
    data = None
    h = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode() if not isinstance(body, (bytes, str)) else (
            body.encode() if isinstance(body, str) else body)
        h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(u, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except (urllib.error.URLError, OSError) as e:
        return 0, str(e)


def compose(*args: str, capture: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", PROJECT, "--project-directory", str(ROOT), *args]
    return subprocess.run(cmd, cwd=ROOT, capture_output=capture, text=True, encoding="utf-8", errors="replace")


# ---------- S3 SigV4 tối thiểu (tạo/kiểm bucket, không cần boto3) ----------
def s3_request(method: str, bucket: str, access: str, secret: str, region: str = "us-east-1"):
    host = f"{HOST}:{PORTS['minio']}"
    now = dt.datetime.now(dt.timezone.utc)
    amz_date, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = f"{method}\n/{bucket}\n\n{canonical_headers}\n{signed}\n{payload_hash}"
    scope = f"{day}/{region}/s3/aws4_request"
    to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"

    def sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k = sign(sign(sign(sign(("AWS4" + secret).encode(), day), region), "s3"), "aws4_request")
    sig = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    headers = {"x-amz-date": amz_date, "x-amz-content-sha256": payload_hash,
               "Authorization": f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={sig}"}
    return http(method, f"http://{host}/{bucket}", headers=headers)
