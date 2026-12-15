"""JWT dùng chung (HS256, iss=vin-day28). Mỗi service TỰ verify, không tin service khác (docs/API-SPEC.md)."""
from __future__ import annotations

import os
import time

import jwt

ISSUER = "vin-day28"
ROLES = {"viewer", "analyst", "admin", "research"}
# research-agent chỉ đọc tài liệu công khai -> cùng mức với viewer khi lọc min_role
ROLE_LEVEL = {"viewer": 1, "research": 1, "analyst": 2, "admin": 3}
DOC_LEVEL = {"viewer": 1, "analyst": 2, "admin": 3}


class AuthError(Exception):
    def __init__(self, message: str, status: int = 401):
        super().__init__(message)
        self.status = status


def _secret() -> str:
    s = os.environ.get("JWT_SECRET", "")
    if len(s) < 24:
        raise RuntimeError("JWT_SECRET thiếu hoặc quá ngắn")
    return s


def issue(sub: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in ROLES:
        raise ValueError(f"vai trò không hợp lệ: {role}")
    now = int(time.time())
    return jwt.encode({"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl_seconds},
                      _secret(), algorithm="HS256")


def verify(token: str) -> dict:
    """Giải mã + kiểm: thuật toán cố định HS256 (không nhận 'none'), issuer, bắt buộc exp/sub/role/iat."""
    try:
        claims = jwt.decode(token, _secret(), algorithms=["HS256"], issuer=ISSUER,
                            options={"require": ["exp", "iat", "sub", "role", "iss"]})
    except jwt.ExpiredSignatureError as e:
        raise AuthError("token hết hạn") from e
    except jwt.PyJWTError as e:
        raise AuthError(f"token không hợp lệ: {type(e).__name__}") from e
    if claims.get("role") not in ROLES:
        raise AuthError("vai trò không hợp lệ", 403)
    return claims


def bearer(header_value: str | None) -> str:
    if not header_value or not header_value.lower().startswith("bearer "):
        raise AuthError("thiếu Authorization: Bearer <token>")
    return header_value.split(" ", 1)[1].strip()
