"""Truy cập lakehouse trên MinIO: bảng Delta (deltalake) và file JSON (pyarrow S3FileSystem).

Trạng thái pipeline CHỈ nằm ở đây (bucket `lake`): không giữ trạng thái trong bộ nhớ tiến trình.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.fs as pafs
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from . import config

STORAGE = {
    "AWS_ACCESS_KEY_ID": config.S3_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": config.S3_SECRET_KEY,
    "AWS_ENDPOINT_URL": config.S3_ENDPOINT,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    # một writer duy nhất (pipeline giữ khóa toàn cục) -> không cần DynamoDB lock
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

_ep = urlparse(config.S3_ENDPOINT)
FS = pafs.S3FileSystem(access_key=config.S3_ACCESS_KEY, secret_key=config.S3_SECRET_KEY,
                       endpoint_override=_ep.netloc, scheme=_ep.scheme, region="us-east-1")


def ensure_bucket() -> None:
    """Tạo bucket `lake` nếu chưa có. Trên máy trống Airflow có thể chạy lượt đầu trước khi `make up` (bootstrap)
    kịp tạo bucket -> bước bronze lỗi 500. Gọi lúc pipeline khởi động và trước mỗi bước."""
    if FS.get_file_info(config.LAKE_BUCKET).type == pafs.FileType.NotFound:
        pafs.S3FileSystem(access_key=config.S3_ACCESS_KEY, secret_key=config.S3_SECRET_KEY,
                          endpoint_override=_ep.netloc, scheme=_ep.scheme, region="us-east-1",
                          allow_bucket_creation=True).create_dir(config.LAKE_BUCKET)


def uri(name: str) -> str:
    return f"s3://{config.LAKE_BUCKET}/{name}"


# ---------------- Delta ----------------
def table(name: str, version: int | None = None) -> DeltaTable | None:
    try:
        return DeltaTable(uri(name), version=version, storage_options=STORAGE)
    except TableNotFoundError:
        return None


def read(name: str, version: int | None = None) -> pa.Table | None:
    t = table(name, version)
    return t.to_pyarrow_table() if t is not None else None


def version(name: str) -> int | None:
    t = table(name)
    return t.version() if t is not None else None


def append(name: str, data: pa.Table) -> int:
    write_deltalake(uri(name), data, mode="append", storage_options=STORAGE)
    return version(name)


def overwrite(name: str, data: pa.Table) -> int:
    write_deltalake(uri(name), data, mode="overwrite", storage_options=STORAGE)
    return version(name)


def content_hash(data: pa.Table | None) -> str | None:
    """Băm nội dung (đã sắp xếp theo cột đầu) để chỉ ghi phiên bản mới khi dữ liệu thật sự đổi."""
    if data is None:
        return None
    rows = data.sort_by([(data.column_names[0], "ascending")]).to_pylist() if data.num_rows else []
    return hashlib.sha256(json.dumps(rows, default=str, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def write_if_changed(name: str, data: pa.Table) -> tuple[bool, int]:
    """Ghi đè nếu nội dung khác bản hiện tại. Trả (changed, version)."""
    current = read(name)
    if current is not None and content_hash(current) == content_hash(data):
        return False, version(name)
    return True, overwrite(name, data)


# ---------------- JSON trên S3 ----------------
def _path(key: str) -> str:
    return f"{config.LAKE_BUCKET}/{key}"


def put_json(key: str, obj) -> None:
    with FS.open_output_stream(_path(key)) as f:
        f.write(json.dumps(obj, ensure_ascii=False, indent=1, default=str).encode("utf-8"))


def get_json(key: str):
    try:
        with FS.open_input_stream(_path(key)) as f:
            return json.loads(f.read().decode("utf-8"))
    except (FileNotFoundError, OSError):
        return None


def list_keys(prefix: str) -> list[str]:
    infos = FS.get_file_info(pafs.FileSelector(_path(prefix), recursive=True, allow_not_found=True))
    n = len(config.LAKE_BUCKET) + 1
    return sorted(i.path[n:] for i in infos if i.type == pafs.FileType.File)


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def stamp(t: dt.datetime | None = None) -> tuple[str, str]:
    """(YYYYMMDD, HHMMSSffffff) cho đường dẫn sắp xếp được theo thời gian."""
    t = t or now()
    return t.strftime("%Y%m%d"), t.strftime("%H%M%S%f")
