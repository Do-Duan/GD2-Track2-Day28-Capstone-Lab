"""sandbox-runner: chạy Python lạ trong container tạm, KHÔNG mạng, FS chỉ đọc, user 65534, luôn xóa sau khi chạy.

Người gọi chỉ gửi `code`: image, lệnh, mount, mạng, giới hạn đều cố định ở đây.
Runtime: gVisor `runsc` nếu Docker có, ngược lại runc + đủ cờ cứng hóa (máy Windows/macOS không có gVisor).
Rủi ro đã biết: runner giữ docker.sock -> chỉ cho lab một người dùng, chỉ nằm trên mạng nội bộ sandbox-net.
"""
from __future__ import annotations

import asyncio
import logging
import os
import secrets
import time
import uuid

import docker
from docker.errors import APIError, NotFound
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("sandbox-runner")

TOKEN = os.environ["SANDBOX_TOKEN"]
IMAGE = os.environ.get("SANDBOX_IMAGE", "python:3.12-slim")
TIMEOUT = float(os.environ.get("SANDBOX_TIMEOUT", "10"))
MEM = os.environ.get("SANDBOX_MEM", "128m")

RUNS = Counter("day28_sandbox_runs_total", "Lượt chạy sandbox", ["outcome"])
SECONDS = Histogram("day28_sandbox_run_seconds", "Thời gian chạy sandbox", buckets=(0.5, 1, 2, 3, 5, 8, 12, 20))

client = docker.from_env(timeout=30)
app = FastAPI(title="sandbox-runner")


def runtime_name() -> str:
    return "runsc" if "runsc" in (client.info().get("Runtimes") or {}) else "runc"


RUNTIME = runtime_name()


def auth(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not secrets.compare_digest(authorization, f"Bearer {TOKEN}"):
        raise HTTPException(401, "cần Bearer SANDBOX_TOKEN")


class RunIn(BaseModel):
    code: str = Field(min_length=1, max_length=8000)


def _run(code: str) -> dict:
    name = f"day28-sbx-{uuid.uuid4().hex[:12]}"
    t0 = time.time()
    c = client.containers.create(
        IMAGE, ["python", "-I", "-c", code], name=name, detach=True,
        network_mode="none", read_only=True, cap_drop=["ALL"], security_opt=["no-new-privileges:true"],
        pids_limit=64, mem_limit=MEM, memswap_limit=MEM, nano_cpus=500_000_000, user="65534:65534",
        tmpfs={"/tmp": "rw,noexec,nosuid,nodev,size=16m"}, working_dir="/tmp", runtime=RUNTIME,
        environment={"HOME": "/tmp", "PYTHONDONTWRITEBYTECODE": "1"}, labels={"vin-day28": "sandbox"},
        stdin_open=False, tty=False, ipc_mode="none",
    )
    timed_out = False
    try:
        c.start()
        try:
            exit_code = c.wait(timeout=TIMEOUT)["StatusCode"]
        except Exception:  # requests ReadTimeout khi quá hạn
            timed_out = True
            try:
                c.kill()
            except APIError:
                pass
            exit_code = 137
        c.reload()
        state = c.attrs.get("State", {})
        stdout = c.logs(stdout=True, stderr=False).decode("utf-8", "replace")
        stderr = c.logs(stdout=False, stderr=True).decode("utf-8", "replace")
        return {"exit_code": exit_code, "timed_out": timed_out,
                "stdout": stdout[:4000], "stderr": stderr[-2000:],
                "oom_killed": bool(state.get("OOMKilled")),
                "runtime": c.attrs.get("HostConfig", {}).get("Runtime") or RUNTIME,
                "seconds": round(time.time() - t0, 3)}
    finally:
        try:
            c.remove(force=True)
        except NotFound:
            pass


@app.get("/health")
def health():
    return {"status": "ok", "runtime": RUNTIME}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/run", dependencies=[Depends(auth)])
async def run(body: RunIn):
    t0 = time.time()
    try:
        out = await asyncio.to_thread(_run, body.code)
    except Exception as e:  # noqa: BLE001
        RUNS.labels("error").inc()
        log.exception("sandbox lỗi hạ tầng")
        raise HTTPException(500, f"sandbox lỗi: {type(e).__name__}") from e
    outcome = "timeout" if out["timed_out"] else ("ok" if out["exit_code"] == 0 else "error")
    RUNS.labels(outcome).inc()
    SECONDS.observe(time.time() - t0)
    return out


@app.get("/probe", dependencies=[Depends(auth)])
async def probe():
    out = await asyncio.to_thread(_run, "import platform,os;print(platform.release());print(os.getuid())")
    lines = out["stdout"].split()
    return {"kernel": lines[0] if lines else None, "uid": int(lines[1]) if len(lines) > 1 else None,
            "runtime": out["runtime"], "network": "none", "read_only": True, "image": IMAGE}
