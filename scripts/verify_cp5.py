#!/usr/bin/env python3
"""Tự kiểm CP5 phần hạ tầng: hợp đồng API agent-api, cô lập sandbox, metrics.
Phần hội thoại (10 case, gồm restart agent-api vẫn nhớ) nằm ở scripts/acceptance.py (`make test`)."""
from __future__ import annotations

import json
import subprocess
import sys

from common import compose, http, load_env, url
from mcp_lite import jwt_issue

ENV = load_env()
results: list[bool] = []


def check(ok: bool, name: str, detail: str = "") -> bool:
    results.append(bool(ok))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)
    return ok


def login(user: str, password: str) -> tuple[int, dict]:
    st, b = http("POST", url("agent-api", "/auth/login"), body={"username": user, "password": password})
    return st, (json.loads(b) if b.startswith("{") else {})


def main() -> int:
    st, b = http("GET", url("agent-api", "/health"))
    port = compose("port", "agent-api", "8000").stdout.strip()
    check(st == 200 and port.startswith("127.0.0.1:"), "agent-api /health", f"cổng {port}")

    # ---- đăng nhập / JWT ----
    st_a, a = login("analyst", ENV["ANALYST_PASSWORD"])
    st_v, v = login("viewer", ENV["VIEWER_PASSWORD"])
    st_bad, _ = login("analyst", "sai-mat-khau")
    st_nouser, _ = login("admin", ENV["ANALYST_PASSWORD"])
    check(st_a == 200 and a.get("role") == "analyst" and st_v == 200 and v.get("role") == "viewer"
          and st_bad == 401 and st_nouser == 401, "/auth/login: analyst/viewer đúng vai trò, sai mật khẩu -> 401",
          f"{st_a}/{st_v}/{st_bad}/{st_nouser}")
    A = {"Authorization": f"Bearer {a['access_token']}"}
    V = {"Authorization": f"Bearer {v['access_token']}"}
    st1, _ = http("POST", url("agent-api", "/chat"), body={"message": "xin chào"})
    st2, _ = http("POST", url("agent-api", "/chat"), body={"message": "xin chào"},
                  headers={"Authorization": "Bearer " + jwt_issue(ENV["JWT_SECRET"], "x", "admin", alg="none")})
    st3, _ = http("POST", url("agent-api", "/chat"), body={"message": "xin chào"},
                  headers={"Authorization": "Bearer " + jwt_issue(ENV["JWT_SECRET"], "x", "research")})
    check(st1 == 401 and st2 == 401 and st3 == 403, "/chat: không token 401, alg=none 401, vai trò research 403",
          f"{st1}/{st2}/{st3}")

    # ---- /tools/call ----
    s_unknown, _ = http("POST", url("agent-api", "/tools/call"), body={"tool": "drop_table", "args": {}}, headers=A)
    s_vcreate, _ = http("POST", url("agent-api", "/tools/call"), body={"tool": "create_credit_request", "args": {}},
                        headers=V)
    s_vask, _ = http("POST", url("agent-api", "/tools/call"), body={"tool": "ask_research_agent", "args": {}},
                     headers=V)
    s_ok, b = http("POST", url("agent-api", "/tools/call"), body={"tool": "describe_dataset", "args": {}}, headers=V)
    check(s_unknown == 404 and s_vcreate == 403 and s_vask == 403 and s_ok == 200,
          "/tools/call: tool lạ 404, viewer create/ask 403, viewer describe_dataset 200",
          f"{s_unknown}/{s_vcreate}/{s_vask}/{s_ok}")
    s_resume, _ = http("POST", url("agent-api", "/chat/resume"), body={"thread_id": "khong-co", "approve": True},
                       headers=V)
    s_resume_a, _ = http("POST", url("agent-api", "/chat/resume"), body={"thread_id": "khong-co", "approve": True},
                         headers=A)
    check(s_resume == 403 and s_resume_a == 404, "/chat/resume: viewer 403, thread không tồn tại 404",
          f"{s_resume}/{s_resume_a}")

    # ---- sandbox ----
    def run(code: str) -> dict:
        st, b = http("POST", url("agent-api", "/tools/call"), body={"tool": "run_python", "args": {"code": code}},
                     headers=A, timeout=90)
        return json.loads(b).get("result", {}) if st == 200 else {"http": st, "body": b[:200]}

    st, b = http("GET", url("agent-api", "/sandbox/probe"), headers=V, timeout=60)
    probe = json.loads(b) if st == 200 else {}
    check(st == 200 and probe.get("runtime") in ("runc", "runsc") and probe.get("uid") == 65534,
          "/sandbox/probe", json.dumps(probe, ensure_ascii=False))
    r = run("print(sum(range(1, 101)))")
    check(r.get("exit_code") == 0 and r.get("stdout", "").strip() == "5050", "sandbox chạy được code", str(r)[:120])
    r = run("import socket\ns=socket.socket();s.settimeout(3)\ns.connect(('1.1.1.1',53))\nprint('CONNECTED')")
    check(r.get("exit_code") != 0 and "CONNECTED" not in r.get("stdout", ""), "sandbox không có mạng",
          r.get("stderr", "").strip().splitlines()[-1:] and r["stderr"].strip().splitlines()[-1])
    r = run("open('/etc/x','w').write('x')")
    check(r.get("exit_code") != 0 and "Read-only" in r.get("stderr", ""), "FS gốc chỉ đọc",
          r.get("stderr", "").strip().splitlines()[-1] if r.get("stderr") else "")
    r = run("import os,stat\np='/tmp/x.sh'\nopen(p,'w').write('#!/bin/sh\\necho RAN')\nos.chmod(p,0o755)\n"
            "import subprocess\nprint(subprocess.run([p],capture_output=True).stdout)")
    check(r.get("exit_code") != 0 and "RAN" not in r.get("stdout", ""), "/tmp ghi được nhưng không exec (noexec)",
          r.get("stderr", "").strip().splitlines()[-1] if r.get("stderr") else "")
    r = run("import os\nst=open('/proc/self/status').read()\n"
            "print(os.getuid(), [l for l in st.splitlines() if l.startswith(('CapEff','NoNewPrivs'))])")
    check(r.get("stdout", "").startswith("65534") and "0000000000000000" in r.get("stdout", "")
          and "NoNewPrivs:\\t1" in r.get("stdout", ""), "user 65534, không capability, no-new-privileges",
          r.get("stdout", "").strip())
    r = run("x = bytearray(512*1024*1024)\nprint('ALLOC')")
    check("ALLOC" not in r.get("stdout", "") and (r.get("oom_killed") or "MemoryError" in r.get("stderr", "")
                                                    or r.get("exit_code") == 137),
          "giới hạn RAM 128 MiB", f"oom_killed={r.get('oom_killed')} exit={r.get('exit_code')}")
    r = run("import os\nn=0\ntry:\n  for i in range(500):\n    if os.fork()==0:\n      import time;time.sleep(5);"
            "os._exit(0)\n    n+=1\nexcept OSError as e:\n  print('LIMIT',n,e)\n")
    check("LIMIT" in r.get("stdout", ""), "giới hạn số tiến trình (pids)", r.get("stdout", "").strip()[:80])
    r = run("while True: pass")
    check(r.get("timed_out") and r.get("exit_code") == 137 and r.get("seconds", 99) < 20,
          "vòng lặp vô hạn bị dừng sau timeout", f"timed_out={r.get('timed_out')} {r.get('seconds')}s")
    left = compose("exec", "-T", "sandbox-runner", "python", "-c",
                   "import docker;print(len(docker.from_env().containers.list(all=True,"
                   "filters={'label':'vin-day28=sandbox'})))").stdout.strip()
    check(left == "0", "container sandbox luôn bị xóa sau khi chạy", f"còn lại {left}")
    cid = compose("ps", "-q", "sandbox-runner").stdout.strip()
    bound = json.loads(subprocess.run(["docker", "inspect", "-f", "{{json .NetworkSettings.Ports}}", cid],
                                      capture_output=True, text=True).stdout or "{}")
    ports = [v for v in bound.values() if v]
    nets = json.loads(compose("config", "--format", "json").stdout)["services"]["sandbox-runner"]["networks"]
    check(not ports and "sandbox-net" in nets, "sandbox-runner không publish cổng, nằm trên sandbox-net (internal)",
          f"networks={sorted(nets)}")

    # ---- metrics ----
    found = {}
    for svc, names in (("agent-api", ["day28_agent_chats_total", "day28_agent_chat_seconds",
                                      "day28_agent_tool_denied_total"]),):
        st, body = http("GET", url("agent-api", "/metrics"))
        for n in names:
            found[n] = any(line.startswith(n) for line in body.splitlines())
    body = compose("exec", "-T", "sandbox-runner", "python", "-c",
                   "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8000/metrics').read()"
                   ".decode())").stdout
    found["day28_sandbox_runs_total"] = "day28_sandbox_runs_total{" in body
    check(all(found.values()), "metrics agent/sandbox", str(found))

    fails = results.count(False)
    print(f"# tổng: {len(results)} mục, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
