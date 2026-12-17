#!/usr/bin/env python3
"""Install and smoke-test Headroom in an isolated Debian/PRoot runtime on Termux.

Android/Bionic does not accept Headroom's manylinux wheels. Debian/PRoot supplies
the glibc userspace those wheels target, avoiding native compilation on the phone.
The proxy is temporary during the smoke test and is never wired into production.
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

VERSION = "0.45.0"
ROOT = Path(__file__).resolve().parents[1]
INTEGRATION_ROOT = Path.home() / ".local" / "share" / "mythveil" / "integrations" / "headroom"
TARGET = INTEGRATION_ROOT / VERSION
PORT = 18787
DISTRO = "debian"
LINUX_VENV = "/opt/mythveil-headroom/venv"
ALLOWED_UPSTREAMS = (
    "https://generativelanguage.googleapis.com,"
    "https://api.groq.com/openai,"
    "http://127.0.0.1:20128"
)


def run(args, timeout=120, env=None, cwd=None):
    return subprocess.run(
        [str(item) for item in args], cwd=str(cwd or ROOT), env=env,
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=timeout, check=False,
    )


def available_memory():
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def port_free(port):
    sock = socket.socket()
    try:
        return sock.connect_ex(("127.0.0.1", port)) != 0
    finally:
        sock.close()


def request_json(url, payload=None, timeout=5):
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {} if payload is None else {"Content-Type": "application/json"}
    request = urllib.request.Request(url, data=body, headers=headers)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.status, json.loads(response.read().decode("utf-8"))


def proot_command(proot, *args, timeout=120):
    return run([proot, "login", DISTRO, "--", *args], timeout=timeout)


def ensure_linux_runtime():
    prefix = Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr"))
    proot = shutil.which("proot-distro")
    if not proot:
        pkg = prefix / "bin" / "pkg"
        if not pkg.is_file():
            raise RuntimeError("Termux pkg manager is unavailable; cannot provision isolated glibc runtime.")
        installed = run([pkg, "install", "-y", "proot-distro"], timeout=900)
        if installed.returncode:
            raise RuntimeError("Could not install isolated proot-distro runtime: " + (installed.stdout or "")[-1800:])
        proot = shutil.which("proot-distro")
    if not proot:
        raise RuntimeError("proot-distro package installed but executable is unavailable.")

    listing = run([proot, "list"], timeout=30)
    if "* " + DISTRO not in (listing.stdout or ""):
        installed = run([proot, "install", DISTRO], timeout=1500)
        listing = run([proot, "list"], timeout=30)
        if "* " + DISTRO not in (listing.stdout or ""):
            raise RuntimeError(
                "Debian userspace is not registered after install; exit="
                + str(installed.returncode)
                + "; distro_list=" + (listing.stdout or "")[-1200:]
                + "; install_output=" + (installed.stdout or "")[-1800:]
            )

    apt_script = (
        "set -e; apt-get update; "
        "DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "
        "python3 python3-venv python3-pip python3-zstandard ca-certificates"
    )
    apt = proot_command(proot, "bash", "-lc", apt_script, timeout=1500)
    if apt.returncode:
        raise RuntimeError("Debian Python runtime setup failed: " + (apt.stdout or "")[-2200:])

    install_script = " ".join([
        "set -e;",
        "mkdir -p /opt/mythveil-headroom;",
        "if [ ! -x " + LINUX_VENV + "/bin/headroom ]; then",
        "python3 -m venv --system-site-packages " + LINUX_VENV + ";",
        LINUX_VENV + "/bin/python -m pip install --disable-pip-version-check --no-cache-dir --only-binary=:all: 'headroom-ai[proxy]==" + VERSION + "';",
        "fi;",
        LINUX_VENV + "/bin/headroom --version",
    ])
    install = proot_command(proot, "bash", "-lc", install_script, timeout=3600)
    if install.returncode:
        raise RuntimeError(
            "Headroom Linux-wheel install failed (source builds are intentionally disabled): "
            + (install.stdout or "")[-3200:]
        )
    return proot, (install.stdout or "").strip()[-500:]


def write_launcher(path, proot):
    path.parent.mkdir(parents=True, exist_ok=True)
    body = """#!/data/data/com.termux/files/usr/bin/sh
set -eu
exec "$PREFIX/bin/proot-distro" login debian -- env \\
  HOME=/root \\
  XDG_CONFIG_HOME=/root/.config/mythveil-headroom \\
  XDG_DATA_HOME=/root/.local/share/mythveil-headroom \\
  XDG_CACHE_HOME=/root/.cache/mythveil-headroom \\
  HEADROOM_BEACON=off \\
  HEADROOM_UPDATE_CHECK=off \\
  DO_NOT_TRACK=1 \\
  HEADROOM_TELEMETRY=off \\
  HEADROOM_DISABLE_KOMPRESS=1 \\
  HEADROOM_HOST=127.0.0.1 \\
  HEADROOM_WORKERS=1 \\
  HEADROOM_MODE=cache \\
  HEADROOM_SAVINGS_PROFILE=coding \\
  HEADROOM_COMPRESS_USER_MESSAGES=1 \\
  HEADROOM_COMPRESSION_MAX_WORKERS=1 \\
  HEADROOM_ALLOWED_BASE_URLS='""" + ALLOWED_UPSTREAMS + """' \\
  HEADROOM_WORKSPACE_DIR=/root/.cache/mythveil-headroom \\
  PYTHONDONTWRITEBYTECODE=1 \\
  /opt/mythveil-headroom/venv/bin/headroom "$@"
"""
    path.write_text(body, encoding="utf-8")
    os.chmod(path, 0o700)


def smoke(headroom, workspace):
    version = run([headroom, "--version"], timeout=60)
    if version.returncode:
        raise RuntimeError("Headroom version check failed: " + (version.stdout or "")[-900:])
    help_result = run([headroom, "proxy", "--help"], timeout=60)
    if help_result.returncode:
        raise RuntimeError("Headroom proxy CLI check failed: " + (help_result.stdout or "")[-900:])
    if not port_free(PORT):
        raise RuntimeError("Headroom smoke port is occupied; existing process left untouched.")

    log = workspace / "proxy-smoke.log"
    with log.open("w", encoding="utf-8") as stream:
        process = subprocess.Popen(
            [str(headroom), "proxy", "--host", "127.0.0.1", "--port", str(PORT),
             "--mode", "token", "--no-telemetry"],
            cwd=str(ROOT), env=os.environ.copy(), stdin=subprocess.DEVNULL,
            stdout=stream, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 90
            stats = None
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    break
                try:
                    status, stats = request_json("http://127.0.0.1:" + str(PORT) + "/health")
                    if status == 200:
                        break
                except Exception:
                    time.sleep(1)
            if process.poll() is not None or not isinstance(stats, dict):
                raise RuntimeError("Headroom proxy did not become healthy: " + log.read_text(encoding="utf-8")[-1800:])

            sample = "".join(
                time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(1796515200 + index * 10)
                )
                + " INFO worker=creator-2 event=heartbeat status=completed action=none\\n"
                for index in range(420)
            ) + (
                "2026-12-06T01:00:00Z ERROR component=storage "
                "incident=MYTHVEIL_HEADROOM_SMOKE message=\\\"disk_unavailable\\\"\\n"
            )
            payload = {
                "model": "gpt-4o",
                "messages": [
                    {"role": "user", "content": "Identify the critical failure in this tool output."},
                    {"role": "tool", "tool_call_id": "headroom-smoke-1", "content": sample},
                ],
                "config": {"mode": "lossy_inline", "target_ratio": 0.5, "protect_recent": 0, "protect_analysis_context": False},
            }
            status, result = request_json(
                "http://127.0.0.1:" + str(PORT) + "/v1/compress",
                payload, timeout=60,
            )
            if status != 200 or not isinstance(result, dict) or not isinstance(result.get("messages"), list):
                raise RuntimeError("Headroom compression endpoint returned an invalid response.")
            rendered = json.dumps(result["messages"], ensure_ascii=False)
            if "MYTHVEIL_HEADROOM_SMOKE" not in rendered:
                raise RuntimeError("Headroom smoke output lost the critical incident marker.")
            if int(result.get("tokens_saved") or 0) <= 0:
                raise RuntimeError("Headroom endpoint is healthy but did not compress the synthetic log payload: " + json.dumps(result, ensure_ascii=False)[:1200])
            return (version.stdout or "").strip(), {
                "tokens_before": result.get("tokens_before"),
                "tokens_after": result.get("tokens_after"),
                "tokens_saved": result.get("tokens_saved"),
                "compression_ratio": result.get("compression_ratio"),
                "transforms_applied": result.get("transforms_applied"),
            }
        finally:
            try:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=10)
            except Exception:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=5)
                except Exception:
                    pass


def main():
    if not os.environ.get("PREFIX", "").startswith("/data/data/com.termux/"):
        raise RuntimeError("Headroom runtime check requires Android Termux.")
    if os.uname().machine not in {"aarch64", "arm64"}:
        raise RuntimeError("Headroom runtime check requires Android ARM64.")
    free = shutil.disk_usage(Path.home()).free
    memory = available_memory()
    if free < 4 * 1024**3 or (memory and memory < 900 * 1024**2):
        raise RuntimeError("Headroom PRoot install held by resource guard: free_bytes=" + str(free)
                           + " available_ram_bytes=" + str(memory))
    if not port_free(PORT):
        raise RuntimeError("Headroom smoke port is occupied; no install attempted.")

    INTEGRATION_ROOT.mkdir(parents=True, exist_ok=True)
    state = Path.home() / ".cache" / "mythveil-agent"
    state.mkdir(parents=True, exist_ok=True)
    workspace = Path(tempfile.mkdtemp(prefix="headroom-smoke-", dir=state))
    stage = None
    try:
        proot, install_version = ensure_linux_runtime()
        if TARGET.is_dir():
            launcher = TARGET / "bin" / "headroom"
            if launcher.is_symlink() or not launcher.is_file():
                raise RuntimeError("Existing Headroom target has no safe launcher; preserving it.")
            existing_launcher = launcher.read_text(encoding="utf-8", errors="replace")
            if "HEADROOM_DISABLE_KOMPRESS=1" not in existing_launcher:
                if not all(marker in existing_launcher for marker in (
                    "HEADROOM_HOST=127.0.0.1", "HEADROOM_ALLOWED_BASE_URLS=",
                    "HEADROOM_TELEMETRY=off", "/opt/mythveil-headroom/venv/bin/headroom",
                )):
                    raise RuntimeError("Existing Headroom launcher is not a recognized Mythveil-managed launcher; preserving it.")
                backup_root = Path.home() / ".cache" / "mythveil-headroom" / "backups"
                backup_root.mkdir(parents=True, exist_ok=True)
                backup = backup_root / ("launcher-" + time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()))
                old_bytes = launcher.read_bytes()
                backup.write_bytes(old_bytes)
                if backup.read_bytes() != old_bytes:
                    raise RuntimeError("Headroom launcher backup verification failed.")
                write_launcher(launcher, proot)
                print("HEADROOM_LAUNCHER=UPGRADED_KOMPRESS_DISABLED")
        else:
            stage = Path(tempfile.mkdtemp(prefix="headroom-stage-", dir=INTEGRATION_ROOT))
            launcher = stage / "bin" / "headroom"
            write_launcher(launcher, proot)

        version, metrics = smoke(launcher, workspace)
        if stage is not None:
            if TARGET.exists():
                raise RuntimeError("Headroom target appeared during install; existing target preserved.")
            stage.rename(TARGET)
            stage = None
        print("HEADROOM_VERSION=" + version)
        print("HEADROOM_RUNTIME=Debian/PRoot (glibc userspace; no Android native compilation)")
        print("HEADROOM_SMOKE=PASS " + json.dumps(metrics, sort_keys=True))
        print("HEADROOM_PATH=" + str(TARGET))
        print("HEADROOM_ALLOWED_UPSTREAMS=" + ALLOWED_UPSTREAMS)
        print("Proxy stopped after smoke test. No persistent service, API key, or production routing was changed.")
        return 0
    finally:
        if stage is not None:
            shutil.rmtree(stage, ignore_errors=True)
        shutil.rmtree(workspace, ignore_errors=True)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print("HEADROOM_RUNTIME=FAILED " + type(exc).__name__ + ": " + str(exc)[:2600], flush=True)
        raise SystemExit(1)
