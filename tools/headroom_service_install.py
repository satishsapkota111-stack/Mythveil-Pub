#!/usr/bin/env python3
"""Install and verify Mythveil's isolated loopback-only Headroom runit service."""
from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

VERSION = "0.45.0"
PORT = 8787
SERVICE = "mythveil-headroom"
MARKER = "MYTHVEIL_HEADROOM_RUN_V1"
TARGET = Path.home() / ".local" / "share" / "mythveil" / "integrations" / "headroom" / VERSION
LAUNCHER = TARGET / "bin" / "headroom"


def run(args, timeout=20):
    return subprocess.run(
        [str(x) for x in args], text=True, stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=timeout, check=False, env=os.environ.copy(),
    )


def available_memory():
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def port_free():
    sock = socket.socket()
    try:
        return sock.connect_ex(("127.0.0.1", PORT)) != 0
    finally:
        sock.close()


def healthy():
    try:
        request = urllib.request.Request("http://127.0.0.1:" + str(PORT) + "/health")
        with urllib.request.urlopen(request, timeout=4) as response:
            body = json.loads(response.read().decode("utf-8"))
            return response.status == 200 and isinstance(body, dict)
    except Exception:
        return False


def request_json(url, payload, timeout=60):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.loads(exc.read().decode("utf-8"))
        except Exception:
            return exc.code, {}


def compression_smoke():
    sample = "".join(
        time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(1796515200 + index * 10))
        + " INFO worker=creator-2 event=heartbeat status=completed action=none\n"
        for index in range(420)
    ) + (
        "2026-12-06T01:00:00Z ERROR component=storage "
        "incident=MYTHVEIL_HEADROOM_PERSISTENT_SMOKE message=\"disk_unavailable\"\n"
    )
    payload = {
        "model": "gpt-4o",
        "messages": [
            {"role": "user", "content": "Identify the critical failure in this tool output."},
            {"role": "tool", "tool_call_id": "headroom-persistent-smoke-1", "content": sample},
        ],
        "config": {
            "mode": "lossy_inline", "target_ratio": 0.5, "protect_recent": 0,
            "protect_analysis_context": False,
        },
    }
    status, result = request_json(
        "http://127.0.0.1:" + str(PORT) + "/v1/compress", payload, timeout=60
    )
    if status != 200 or not isinstance(result, dict) or not isinstance(result.get("messages"), list):
        raise RuntimeError("Persistent Headroom compression endpoint returned an invalid response.")
    rendered = json.dumps(result["messages"], ensure_ascii=False)
    if "MYTHVEIL_HEADROOM_PERSISTENT_SMOKE" not in rendered:
        raise RuntimeError("Persistent Headroom compression lost the critical incident marker.")
    saved = int(result.get("tokens_saved") or 0)
    if saved <= 0:
        raise RuntimeError("Persistent Headroom proxy is healthy but saved no tokens.")
    return {
        "tokens_before": result.get("tokens_before"),
        "tokens_after": result.get("tokens_after"),
        "tokens_saved": saved,
        "compression_ratio": result.get("compression_ratio"),
        "transforms_applied": result.get("transforms_applied"),
    }


def service_running(sv):
    result = run([sv, "status", SERVICE], timeout=10)
    output = (result.stdout or "").strip()
    return result.returncode == 0 and output.startswith("run:") and SERVICE in output, output


def main():
    prefix_value = os.environ.get("PREFIX", "")
    if not prefix_value.startswith("/data/data/com.termux/") or os.uname().machine not in {"aarch64", "arm64"}:
        raise RuntimeError("Headroom service requires Android Termux ARM64.")
    prefix = Path(prefix_value)
    sv = shutil.which("sv")
    if not sv:
        raise RuntimeError("Termux runit sv command is unavailable.")
    if LAUNCHER.is_symlink() or not LAUNCHER.is_file() or not os.access(LAUNCHER, os.X_OK):
        raise RuntimeError("Verified isolated Headroom launcher is missing or unsafe.")
    launcher_text = LAUNCHER.read_text(encoding="utf-8", errors="replace")
    required = (
        "HEADROOM_HOST=127.0.0.1", "HEADROOM_DISABLE_KOMPRESS=1",
        "HEADROOM_TELEMETRY=off", "HEADROOM_BEACON=off",
        "HEADROOM_WORKERS=1", "HEADROOM_MODE=cache",
        "HEADROOM_ALLOWED_BASE_URLS=",
    )
    if not all(item in launcher_text for item in required):
        raise RuntimeError("Headroom launcher does not meet the loopback/structural-only privacy contract.")

    free = shutil.disk_usage(Path.home()).free
    memory = available_memory()
    if free < 1024**3 or (memory and memory < 700 * 1024**2):
        raise RuntimeError(
            "Headroom service held by resource guard: free_bytes=" + str(free)
            + " available_ram_bytes=" + str(memory)
        )

    service_dir = prefix / "var" / "service" / SERVICE
    run_file = service_dir / "run"
    if service_dir.is_symlink() or (service_dir.exists() and not service_dir.is_dir()):
        raise RuntimeError("Headroom runit service path is not a regular directory; preserving it.")
    if run_file.is_symlink() or (run_file.exists() and not run_file.is_file()):
        raise RuntimeError("Headroom runit run path is not a regular file; preserving it.")

    body = (
        "#!/data/data/com.termux/files/usr/bin/sh\n"
        "# " + MARKER + "\n"
        "set -eu\n"
        'cd "$HOME/Mythveil" || exit 1\n'
        'mkdir -p "$HOME/.cache/mythveil-headroom"\n'
        'exec >> "$HOME/.cache/mythveil-headroom/service.log" 2>&1\n'
        'exec "$HOME/.local/share/mythveil/integrations/headroom/' + VERSION
        + '/bin/headroom" proxy --host 127.0.0.1 --port ' + str(PORT)
        + ' --no-telemetry\n'
    )

    known_service = False
    if run_file.is_file():
        old = run_file.read_text(encoding="utf-8", errors="replace")
        if MARKER not in old:
            raise RuntimeError("Unknown runit service already uses the Headroom service name; preserving it.")
        known_service = True
        if old != body:
            down = run([sv, "down", SERVICE], timeout=20)
            if down.returncode not in (0, 1):
                raise RuntimeError("Could not safely stop existing Mythveil Headroom service: " + (down.stdout or "")[-500:])
            backup_root = Path.home() / ".cache" / "mythveil-headroom" / "backups"
            backup_root.mkdir(parents=True, exist_ok=True)
            backup = backup_root / ("run-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
            backup.write_text(old, encoding="utf-8")
            if backup.read_text(encoding="utf-8") != old:
                raise RuntimeError("Headroom service backup verification failed.")
    else:
        service_dir.mkdir(parents=True, exist_ok=True)

    if not run_file.is_file() or run_file.read_text(encoding="utf-8", errors="replace") != body:
        temporary = run_file.with_name("run.tmp")
        temporary.write_text(body, encoding="utf-8")
        os.chmod(temporary, 0o700)
        os.replace(temporary, run_file)

    running, _ = service_running(sv) if known_service else (False, "")
    ok = running and healthy()
    if not ok:
        if not port_free():
            raise RuntimeError("Headroom port 8787 is occupied by an unknown process; no service started.")
        up = run([sv, "up", SERVICE], timeout=25)
        if up.returncode:
            raise RuntimeError("runit could not start Headroom: " + (up.stdout or "")[-900:])

    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if healthy():
            break
        time.sleep(1)
    else:
        status = run([sv, "status", SERVICE], timeout=10)
        run([sv, "down", SERVICE], timeout=20)
        raise RuntimeError(
            "Headroom runit service did not pass its loopback health check: "
            + (status.stdout or "")[-500:]
        )

    running, status_text = service_running(sv)
    if not running:
        raise RuntimeError("Headroom health endpoint answered but runit does not own the service: " + status_text[:500])
    memory_after = available_memory()
    if memory_after and memory_after < 400 * 1024**2:
        run([sv, "down", SERVICE], timeout=20)
        raise RuntimeError("Headroom service stopped by post-start memory guard: available_ram_bytes=" + str(memory_after))
    try:
        compression_metrics = compression_smoke()
    except Exception:
        run([sv, "down", SERVICE], timeout=20)
        raise
    status = run([sv, "status", SERVICE], timeout=10)
    print("HEADROOM_SERVICE=RUNNING")
    print("HEADROOM_SERVICE_COMPRESSION=PASS " + json.dumps(compression_metrics, sort_keys=True))
    print("HEADROOM_VERSION=" + VERSION)
    print("HEADROOM_BIND=127.0.0.1:" + str(PORT))
    print("HEADROOM_HEALTH=PASS")
    print("HEADROOM_RUNIT_STATUS=" + (status.stdout or "").strip()[:300])
    print("HEADROOM_FREE_BYTES=" + str(shutil.disk_usage(Path.home()).free))
    print("HEADROOM_AVAILABLE_RAM_BYTES=" + str(available_memory()))
    print("MYTHVEIL_HEADROOM_ENABLED remains unchanged; production provider routing stays disabled.")
    print("No API keys, prompt logging, remote proxy, Creator jobs or publishing actions were used.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print("HEADROOM_SERVICE=FAILED " + type(exc).__name__ + ": " + str(exc)[:1600], flush=True)
        raise SystemExit(1)
