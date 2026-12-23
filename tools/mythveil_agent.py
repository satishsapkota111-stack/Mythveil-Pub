from __future__ import annotations
import ast
import base64
import concurrent.futures
import fcntl
import hashlib
import difflib
import json
import os
import re
import shlex
import shutil
import signal
import socket
import ssl
import sqlite3
import subprocess
import sys
import threading
import tempfile
import uuid
import time
from datetime import datetime, timezone
from pathlib import Path
ROOT = (Path.home() / "Mythveil").resolve()
AGENT_BUILD = "2026-12-22.01"
BRANCH = "bridge-prep"
HEALTH_BRANCH = "agent-health"
REMOTE = "git@github.com:satishsapkota111-stack/Mythveil.git"
REQUEST = "tools/requests/next.json"
REQUEST_QUEUE = "tools/requests/queue"
REPORT = "tools/reports/latest.json"
REQUEST_REPORTS = "tools/reports/requests"
MAX_CONCURRENT_REQUESTS = 1
MAX_QUEUE_ARCHIVE_BATCH = 200
MAX_QUEUE_SCAN_ENTRIES = 10000
POLL_SECONDS = max(60, int(os.environ.get("MYTHVEIL_AGENT_POLL_SECONDS", "180")))
_AGENT_DRAINING = threading.Event()
MAX_REQUEST_BYTES = 3 * 1024 * 1024
# Creator Bot exceeds the former 320 KiB cap; the old limit silently held
# its updates, leaving device-side command fixes unapplied. Keep a bounded cap
# with enough headroom for the current bot source and JSON inspection requests.
MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_FILES = 12
ADMIN_SERVICE_NAME = "mythveil-admin"
CREATOR_SUPERVISOR_SERVICE_NAME = "mythveil-creator"
ADMIN_RELOAD_STABLE_SECONDS = 30
ADMIN_RELOAD_RETRY_SECONDS = 180
STATE_DIR = Path.home() / ".cache" / "mythveil-agent"
STATE_FILE = STATE_DIR / "state.json"
DENIED_PARTS = {"secrets", "models", "audio", "logs", "runtime", "data",
                "jobs", "state", "videos", "storage", "backups", "__pycache__"}
DENIED_SUFFIXES = (".db", ".sqlite", ".sqlite3", ".mp4", ".mov", ".png",
                   ".jpg", ".jpeg", ".webp", ".wav", ".mp3", ".pyc",
                   ".pem", ".key")
EXACT_FILES = {
    ".github/workflows/offline-validation.yml", ".gitignore", "README.md", "config/niche_catalog.json",
    "engine/README.md", "engine/controller.py", "engine/idea_delivery.py", "engine/intelligence.py", "engine/model_queue.py", "engine/model_router.py",
    "engine/intelligence_cli.py", "engine/production_cli.py",
    "engine/telegram_adapter.py", "engine/youtube_api.py",
    "engine/pipeline/__init__.py", "engine/pipeline/approvals.py",
    "engine/production_modes.py", "engine/config/renderers.json",
    "engine/pipeline/content_profiles.py", "engine/pipeline/workflow_routing.py",
    "engine/pipeline/special_renderer_registry.py",
    "engine/pipeline/story_visual_director.py", "engine/pipeline/director_project.py",
    "engine/pipeline/director_native_authoring.py", "engine/pipeline/director_renderer.py",
    "engine/pipeline/director_special_renderer.py",
    "engine/pipeline/director_b10_generic.py", "engine/b10/native_project/build.py",
    "engine/pipeline/remote_renderer_client.py", "engine/pipeline/stickstage_adapter.py",
    "engine/pipeline/stickstage_renderer.py", "engine/pipeline/test_harness.py",
    "engine/pipeline/test_adapters.py", "tools/run_end_to_end_test.py",
    "tools/stickstage_smoke_request.json",
    "tools/stickstage_full_request.json",
    "engine/assets/stickstage/characters/nova.json", "engine/assets/stickstage/characters/nova.md",
    "engine/assets/stickstage/characters/pip.json", "engine/assets/stickstage/characters/pip.md",
    "engine/assets/stickstage/characters/mira.json", "engine/assets/stickstage/characters/mira.md",
    "engine/assets/stickstage/characters/jax.json", "engine/assets/stickstage/characters/jax.md",
    "engine/tests/test_content_profiles.py",
    "engine/tests/test_story_duration_policy.py", "engine/tests/test_stickstage_adapter.py",
    "engine/tests/test_stickstage_renderer_contract.py", "engine/tests/test_renderer_production_gates.py",
    "engine/tests/test_stickmen_routing.py",
    "engine/tests/test_story_visual_director.py", "engine/tests/test_director_project.py",
    "engine/tests/test_director_native_authoring.py", "engine/tests/test_director_native_b10_contract.py",
    "engine/tests/test_director_renderer_contract.py",
    "engine/tests/test_director_private_assets.py", "engine/tests/test_director_renderer_guard.py",
    "engine/tests/test_director_script_payload_preservation.py",
    "engine/tests/test_director_b10_generic_contract.py", "engine/tests/test_director_b10_renderer.py",
    "engine/pipeline/audio_library.py", "engine/pipeline/delivery.py",
    "engine/pipeline/distribution.py", "engine/pipeline/example_script.json",
    "engine/pipeline/metadata.py", "engine/pipeline/niche_config.py",
    "engine/pipeline/production.py", "engine/pipeline/workflow_routing.py", "engine/pipeline/retention.py",
    "engine/pipeline/state.py", "engine/pipeline/subtitle_engine.py", "engine/pipeline/animation_2d.py", "engine/pipeline/illustrated_renderer.py", "engine/pipeline/orchestrator.py", "engine/pipeline/agnes_renderer.py",
    "engine/idea_sources.py", "engine/idea_history.py", "engine/pipeline/how_pipeline.py", "engine/pipeline/whatif_pipeline.py", "engine/pipeline/why_pipeline.py",
    "creator/inbox/how_pipeline.py", "tests/test_how_pipeline.py",
    "creator/bot.py", "creator/inbox/idea_delivery.py", "creator/inbox/trends_engine.py", "creator/ready_script_template.json", "manuals/PROJECT_MASTER_MANUAL.md", "manuals/PROJECT_MASTER_MANUAL.json",
    "multibot/bridge.py", "multibot/jarvis_operations.py", "multibot/jarvis_operations_evidence.py", "multibot/jarvis_notifications.py", "multibot/jarvis.py", "multibot/telegram_runtime.py", "multibot/repair_book.json",
    "multibot/jarvis_runtime.py", "multibot/jarvis_service.py",
    "multibot/jarvis_telegram_host.py", "multibot/jarvis_github_bridge.py",
    "multibot/jarvis_legacy_services.py",
    "engine/jarvis_context_optimizer.py",
    "tools/install_jarvis_runtime_service.sh",
    "tools/services/mythveil-jarvis/run", "tools/services/mythveil-jarvis/finish",
    "multibot/control.py", "multibot/supervisor.py",
    "tools/termux_bridge.py", "tools/animation_2d_tests.py", "tools/how_whatif_contract_tests.py", "tools/ai_pipeline_contract_tests.py", "tools/workflow_routing_contract_tests.py",
    "tools/agnes_adapter_tests.py", "tools/idea_delivery_contract_tests.py", "tools/jarvis_operations_tests.py", "tools/jarvis_tests.py", "tools/bot_health_tests.py", "tools/telegram_runtime_tests.py", "tools/agent_queue_tests.py", "tools/source_integrity_tests.py", "tools/animation_2d_preview.py", "tools/run_end_to_end_test.py",
    "tools/inspect_creator_integration.py", "tools/patch_creator_bot.py",
    "tools/README.md", "tools/SERVICE.md",
    "tools/install_termux_agent.sh", "tools/mythveil_agent.py", "tools/apply_provider_fallback_patch_v2.py",
    "admin/legacy_admin/admin_bot.py",
    "engine/pipeline/test_harness.py", "tests/test_pipeline_test_harness.py",
    "tools/requests/next.json", "tools/reports/latest.json",
}
RETIRED_SOURCE_FILES = {
    "multibot/jarvis_recovery.py",
    "multibot/jarvis_recovery_evidence.py",
    "tools/jarvis_recovery_tests.py",
    "tools/headroom_adapter_tests.py",
    "tools/headroom_runtime_check.py",
    "tools/headroom_service_install.py",
    "tools/omniroute_integration_tests.py",
    "tools/omniroute_provider_transfer.py",
}
WRITABLE_FILES = EXACT_FILES - {
    "tools/requests/next.json", "tools/reports/latest.json"
}
class AgentError(Exception):
    pass

_REQUEST_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=MAX_CONCURRENT_REQUESTS, thread_name_prefix="mythveil-request")
_REQUEST_FUTURES: dict[str, concurrent.futures.Future] = {}
_REQUEST_FUTURES_LOCK = threading.RLock()
_REQUEST_STATE_LOCK = threading.RLock()
_REPORT_LOCK = threading.RLock()
_PACKAGE_INSTALL_LOCK = threading.Lock()
_CONTROL_MUTATION_LOCK = threading.Lock()
_AGENT_RELOAD_PENDING = threading.Event()
_PACKAGE_ACTIONS = {
    "tool_manager_install", "zeroclaw_runtime_check", "openfilm_runtime_check", "candidate_browser_setup",
}
_REQUEST_FUTURE_ACTIONS: dict[str, str] = {}
def run_bounded(args: list[str] | tuple[str, ...], *, cwd: Path = ROOT,
                env: dict[str, str] | None = None, timeout: int = 90,
                text: bool = True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                input_data: str | bytes | None = None) -> subprocess.CompletedProcess:
    command = [str(part) for part in args]
    process = subprocess.Popen(
        command, cwd=cwd, env=env, text=text,
        stdin=subprocess.PIPE if input_data is not None else subprocess.DEVNULL,
        stdout=stdout, stderr=stderr, start_new_session=True,
    )
    try:
        output, error = process.communicate(input=input_data, timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            output, error = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            output, error = process.communicate()
        raise subprocess.TimeoutExpired(
            command, timeout, output=output, stderr=error
        )
    return subprocess.CompletedProcess(command, process.returncode, output, error)
def ssh_env(port: int) -> dict[str, str]:
    if port not in {22, 443}:
        raise AgentError("Unsupported GitHub SSH port")
    env = os.environ.copy()
    home = Path.home()
    prefix = Path(env.get("PREFIX", "/data/data/com.termux/files/usr"))
    socket = env.get("MYTHVEIL_SSH_AUTH_SOCK", str(prefix / "var/run/mythveil-agent-ssh-agent.socket"))
    if not Path(socket).exists():
        raise AgentError("Persistent Mythveil SSH-agent socket is unavailable. Run tools/install_termux_agent.sh once and unlock the GitHub key with ssh-add.")
    env["SSH_AUTH_SOCK"] = socket
    host = "ssh.github.com" if port == 443 else "github.com"
    command = [
        "ssh", "-o", "BatchMode=yes",
        "-o", "IdentitiesOnly=yes",
        "-o", "IdentityAgent=" + socket,
        "-i", str(home / ".ssh" / "id_ed25519"),
        "-o", "UserKnownHostsFile=" + str(home / ".ssh" / "known_hosts"),
        "-o", "HostKeyAlias=github.com",
        "-o", "ConnectTimeout=15",
        "-o", "ServerAliveInterval=15",
        "-o", "ServerAliveCountMax=2",
        "-o", "HostName=" + host,
        "-p", str(port),
    ]
    env["GIT_SSH_COMMAND"] = " ".join(shlex.quote(part) for part in command)
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env
def run_git(*args: str, timeout: int = 90) -> str:
    try:
        p = run_bounded(["git", *args], cwd=ROOT, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise AgentError(
            "Git command timed out after " + str(timeout)
            + "s; its complete Git/SSH process group was terminated."
        ) from exc
    if p.returncode:
        raise AgentError((p.stderr or p.stdout).strip()[:1200] or "git command failed")
    return p.stdout.strip()
def fetch_branch() -> None:
    args = [
        "git", "fetch", "--no-tags", "--filter=blob:none",
        "--no-recurse-submodules", "origin",
        "+" + BRANCH + ":refs/remotes/origin/" + BRANCH
    ]
    failures = []
    for port, timeout in ((443, 180), (22, 60)):
        try:
            result = run_bounded(args, cwd=ROOT, env=ssh_env(port), timeout=timeout)
        except (subprocess.TimeoutExpired, AgentError) as exc:
            failures.append("SSH port " + str(port) + ": " + str(exc)[:300])
            continue
        if result.returncode == 0:
            return
        detail = (result.stderr or result.stdout).strip()[:400]
        failures.append("SSH port " + str(port) + ": " + (detail or "Git fetch failed"))
    # Public read-only fallback: HTTPS is independent of the SSH key, agent socket,
    # and ssh.github.com DNS. Preserve origin and all push/authentication settings.
    https = "https://github.com/satishsapkota111-stack/Mythveil.git"
    try:
        result = run_bounded(
            ["git", "fetch", "--no-tags", "--filter=blob:none",
             "--no-recurse-submodules", https,
             "+" + BRANCH + ":refs/remotes/origin/" + BRANCH],
            cwd=ROOT, env={**os.environ, "GIT_TERMINAL_PROMPT": "0"}, timeout=180,
        )
    except subprocess.TimeoutExpired:
        failures.append("HTTPS fallback timed out after 180s")
    else:
        if result.returncode == 0:
            return
        detail = (result.stderr or result.stdout).strip()[:500]
        failures.append("HTTPS fallback: " + (detail or "Git fetch failed"))
    raise AgentError("Git fetch failed on SSH and HTTPS routes; " + " | ".join(failures))
def push_env() -> dict[str, str]:
    primary = ssh_env(443)
    alternate = ssh_env(22)
    command = primary.get("GIT_SSH_COMMAND", "ssh -p 443")
    fallback = alternate.get("GIT_SSH_COMMAND", "ssh -p 22")
    primary["GIT_SSH_COMMAND"] = (
        "sh -c " + shlex.quote(command + ' "$@" || ' + fallback + ' "$@"') + " sh"
    )
    return primary
_AGENT_LOCK_HANDLE = None
def acquire_agent_lock() -> bool:
    global _AGENT_LOCK_HANDLE
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    handle = (STATE_DIR / "agent.lock").open("a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return False
    handle.seek(0)
    handle.truncate()
    handle.write(str(os.getpid()) + "\n")
    handle.flush()
    _AGENT_LOCK_HANDLE = handle
    return True
def verify_process_group_timeout_cleanup() -> None:
    child = "import time; time.sleep(30)"
    parent = (
        "import subprocess,sys,time; "
        "p=subprocess.Popen([sys.executable,'-c',sys.argv[1]]); "
        "print(p.pid,flush=True); time.sleep(30)"
    )
    try:
        run_bounded([sys.executable, "-c", parent, child], timeout=1)
    except subprocess.TimeoutExpired as exc:
        captured = exc.output or ""
        if isinstance(captured, bytes):
            captured = captured.decode("utf-8", "replace")
        lines = captured.strip().splitlines()
        if not lines or not lines[-1].strip().isdigit():
            raise AgentError("Timeout cleanup regression could not identify child process")
        child_pid = int(lines[-1].strip())
    else:
        raise AgentError("Timeout cleanup regression did not time out")
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        try:
            stat = Path("/proc").joinpath(str(child_pid), "stat").read_text()
            state = stat.rsplit(")", 1)[1].strip().split()[0]
            if state == "Z":
                return
        except FileNotFoundError:
            return
        except (OSError, IndexError):
            pass
        time.sleep(0.1)
    raise AgentError("Timed-out Git-style child survived process-group termination")
def verify_repo() -> None:
    if not ROOT.is_dir() or run_git("rev-parse", "--show-toplevel") != str(ROOT):
        raise AgentError("Mythveil repository path check failed")
    if run_git("branch", "--show-current") != BRANCH:
        raise AgentError("Agent paused: local branch is not bridge-prep")
    if run_git("remote", "get-url", "origin") != REMOTE:
        raise AgentError("Agent paused: origin remote mismatch")
    if not run_git("config", "--get", "user.name") or not run_git("config", "--get", "user.email"):
        raise AgentError("Git commit identity is not configured")
def ensure_safe_worktree() -> None:
    if subprocess.run(["git", "diff", "--quiet"], cwd=ROOT).returncode:
        raise AgentError("Agent paused: tracked local changes detected")
    if subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=ROOT).returncode:
        raise AgentError("Agent paused: staged local changes detected")
def safe_path(rel: str) -> Path:
    allowed_suffixes = {
        ".py", ".md", ".txt", ".json", ".toml", ".yaml", ".yml",
        ".sh", ".ini", ".cfg", ".xml", ".html", ".css", ".js",
        ".ts", ".tsx", ".jsx", ".sql", ".csv", ".gradle", ".kts",
        ".properties", ".gitignore"
    }
    if not isinstance(rel, str) or not rel or len(rel) > 240:
        raise AgentError("Invalid repository path")
    p = Path(rel)
    denied_parts = set(part.casefold() for part in p.parts) & DENIED_PARTS
    if (p.is_absolute() or ".." in p.parts or "\\\\" in rel
            or (denied_parts - ({"inbox"} if rel == "creator/inbox/trends_engine.py" else set()))
            or rel.endswith(DENIED_SUFFIXES)):
        raise AgentError("Unsafe path rejected")
    if any(any(term in part.casefold() for term in
               ("secret", "credential", "token", "password", "private")) for part in p.parts):
        raise AgentError("Sensitive path rejected")
    if rel not in WRITABLE_FILES and p.suffix.casefold() not in allowed_suffixes and p.name not in {".gitignore", "Dockerfile", "Makefile"}:
        raise AgentError("Only normal text source, config and documentation files are supported")
    if rel in {"tools/requests/next.json", "tools/reports/latest.json", "tools/reports/agent-health.json"}:
        raise AgentError("Bridge control-plane paths are read-only")
    target = ROOT / p
    if target.is_symlink():
        raise AgentError("Symbolic-link targets are not accepted")
    resolved_parent = target.parent.resolve()
    try:
        resolved_parent.relative_to(ROOT)
    except ValueError as exc:
        raise AgentError("Path escapes repository root") from exc
    return target
def validate_text(rel: str, text: str) -> None:
    if not isinstance(text, str) or len(text.encode("utf-8")) > MAX_FILE_BYTES:
        raise AgentError(f"Invalid or oversized content for {rel}")
    if "\x00" in text:
        raise AgentError(f"Binary content rejected for {rel}")
    if rel.endswith(".py"):
        ast.parse(text, filename=rel)
    elif rel.endswith(".json"):
        json.loads(text)
def materialize_remote_branch_snapshot(branch: str = BRANCH):
    if branch != BRANCH:
        raise AgentError("Requested validation branch is not allowlisted.")
    failures = []
    for port in (443, 22):
        fetched = run_bounded(
            ["git", "fetch", "--no-tags", "--filter=blob:none",
             "--no-recurse-submodules", "origin",
             "+" + branch + ":refs/remotes/origin/" + branch],
            cwd=ROOT, env=ssh_env(port), timeout=90,
        )
        if fetched.returncode == 0:
            break
        failures.append("port " + str(port) + ": " + (fetched.stderr or fetched.stdout or "fetch failed")[:400])
    else:
        https = "https://github.com/satishsapkota111-stack/Mythveil.git"
        try:
            fetched = run_bounded(
                ["git", "fetch", "--no-tags", "--filter=blob:none",
                 "--no-recurse-submodules", https,
                 "+" + branch + ":refs/remotes/origin/" + branch],
                cwd=ROOT, env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
                timeout=180,
            )
        except subprocess.TimeoutExpired:
            failures.append("HTTPS fallback timed out after 180s")
        else:
            if fetched.returncode == 0:
                failures = []
            else:
                failures.append("HTTPS fallback: " +
                                (fetched.stderr or fetched.stdout or "fetch failed")[:400])
        if failures:
            raise AgentError("Could not fetch validation branch: " + " | ".join(failures))
    import io
    import tarfile
    import tempfile
    commit = run_git("rev-parse", "--short", f"origin/{branch}")
    archive = run_bounded(
        ["git", "archive", "--format=tar", f"origin/{branch}"],
        cwd=ROOT, timeout=90, text=False,
    )
    if archive.returncode != 0 or not isinstance(archive.stdout, bytes):
        raise AgentError("Could not create a source archive for origin/" + BRANCH)
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    temporary = tempfile.TemporaryDirectory(prefix="branch-snapshot-", dir=STATE_DIR)
    snapshot = Path(temporary.name).resolve()
    try:
        with tarfile.open(fileobj=io.BytesIO(archive.stdout), mode="r:") as bundle:
            for member in bundle.getmembers():
                relative = Path(member.name)
                if relative.is_absolute() or ".." in relative.parts:
                    raise AgentError("Unsafe path in fetched source archive.")
                relative_parts = {part.casefold() for part in relative.parts}
                safe_inbox_entry = (
                    member.name.rstrip("/") in {
                        "creator/inbox",
                        "creator/inbox/trends_engine.py",
                        "creator/inbox/idea_delivery.py",
                    }
                )
                if (
                    (relative_parts & (DENIED_PARTS - {"inbox"}))
                    or ("inbox" in relative_parts and not safe_inbox_entry)
                ):
                    continue
                if member.isdir():
                    (snapshot / relative).mkdir(parents=True, exist_ok=True)
                    continue
                if not member.isfile():
                    raise AgentError("Non-regular file in fetched source archive.")
                target = snapshot / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                stream = bundle.extractfile(member)
                if stream is None:
                    raise AgentError("Could not read a source archive member.")
                target.write_bytes(stream.read())
        return temporary, snapshot, commit
    except Exception:
        temporary.cleanup()
        raise
def syntax_check_remote_branch() -> tuple[int, str]:
    temporary, snapshot, commit = materialize_remote_branch_snapshot()
    python_count = 0
    json_count = 0
    try:
        for path in snapshot.rglob("*"):
            if not path.is_file() or path.is_symlink():
                continue
            if set(part.casefold() for part in path.relative_to(snapshot).parts) & DENIED_PARTS:
                continue
            relative = str(path.relative_to(snapshot)).replace(os.sep, "/")
            if path.suffix == ".py":
                ast.parse(path.read_text(encoding="utf-8"), filename=relative)
                python_count += 1
            elif path.suffix == ".json":
                try:
                    json.loads(path.read_text(encoding="utf-8"))
                except json.JSONDecodeError as exc:
                    return 1, (
                        f"remote_commit={commit}; invalid JSON: {relative}; "
                        f"line={exc.lineno}; column={exc.colno}; detail={exc.msg}"
                    )
                json_count += 1
        return 0, (
            f"remote_commit={commit}; Python syntax checked: {python_count}; "
            f"JSON checked: {json_count}; PASS: fetched branch source parsed without "
            "checkout, merge, service, provider or production activity."
        )
    finally:
        temporary.cleanup()
def run_remote_offline_tests(branch: str = BRANCH) -> tuple[int, str]:
    """Run the repository's current CI-equivalent offline suite on an exact branch snapshot."""
    temporary, snapshot, commit = materialize_remote_branch_snapshot(branch)
    results = []
    try:
        steps = [
            ("compile project Python sources",
             [sys.executable, "-m", "compileall", "-q",
              "engine", "creator", "tools", "admin", "multibot"], 240, None),
            ("adaptive story scene planning",
             [sys.executable, "engine/tests/test_adaptive_scene_planning.py"], 300, None),
            ("engine policy and visual unit tests",
             [sys.executable, "-m", "unittest", "discover", "-s", "engine/tests", "-v"], 360, "engine"),
            ("social metadata and isolated test harness",
             [sys.executable, "tests/test_pipeline_test_harness.py"], 300, None),
            ("Jarvis operations and incident governance",
             [sys.executable, "tools/jarvis_operations_tests.py"], 420, None),
            ("Jarvis engineering postcondition and governance tests",
             [sys.executable, "tools/jarvis_tests.py"], 300, None),
            ("Telegram responsiveness health classification",
             [sys.executable, "tools/bot_health_tests.py"], 180, None),
            ("Responsive Telegram background dispatch",
             [sys.executable, "tools/telegram_runtime_tests.py"], 180, None),
            ("Agent terminal queue scan efficiency",
             [sys.executable, "tools/agent_queue_tests.py"], 180, None),
            ("Repository-wide duplicate declaration audit",
             [sys.executable, "tools/source_integrity_tests.py"], 180, None),
            ("Creator Supervisor process adoption",
             [sys.executable, "tools/supervisor_adoption_tests.py"], 300, "multibot"),
            ("How and What If workflow contracts",
             [sys.executable, "tools/how_whatif_contract_tests.py"], 420, None),
            ("Canonical idea delivery compatibility",
             [sys.executable, "tools/idea_delivery_contract_tests.py"], 180, "creator/inbox"),
            ("AI pipeline and mode compatibility contracts",
             [sys.executable, "tools/ai_pipeline_contract_tests.py"], 420, None),
            ("workflow routing contracts",
             [sys.executable, "tools/workflow_routing_contract_tests.py"], 300, None),
            ("Termux installer shell syntax",
             ["bash", "-n", "tools/install_termux_agent.sh"], 60, None),
            ("Agent, watchdog and runit-adopter Python syntax",
             [sys.executable, "-m", "py_compile", "tools/mythveil_agent.py",
              "tools/mythveil_agent_watchdog.py", "tools/runit_adopt.py"], 120, None),
            ("Agent watchdog recovery safety",
             [sys.executable, "tools/mythveil_agent_watchdog_tests.py"], 240, None),
            ("Agent durable report-outbox retry and validation",
             [sys.executable, "tools/mythveil_agent_report_outbox_tests.py"], 120, None),
            ("Agent request-state merge and no-replay regression",
             [sys.executable, "tools/mythveil_agent_state_tests.py"], 120, None),
            ("runit adoption identity safety",
             [sys.executable, "tools/runit_adopt_tests.py"], 240, None),
            ("Cf/An motion and delivery contracts",
             [sys.executable, "tools/animation_2d_tests.py"], 420, None),
            ("Stickmen animated preview and no-legacy-renderer contract",
             [sys.executable, "tools/animation_2d_preview.py"], 240, None),
        ]
        for label, command, timeout, pythonpath in steps:
            env = os.environ.copy()
            if pythonpath:
                env["PYTHONPATH"] = str(snapshot / pythonpath)
            process = run_bounded(command, cwd=snapshot, env=env, timeout=timeout)
            output = "\n".join(
                part.strip() for part in (process.stdout or "", process.stderr or "")
                if part and part.strip()
            )
            if process.returncode:
                return process.returncode, (
                    f"remote_commit={commit}; {label} FAILED: " + output[-5000:]
                )
            results.append(label + ": PASS")
            if output:
                results.append(output[-1200:])
        preview_source = (snapshot / "tools" / "animation_2d_preview.py").read_text(encoding="utf-8")
        if ("pipeline.stickmen_renderer" not in preview_source
                or "osatura" in preview_source.casefold()
                or "pipeline.illustrated_renderer" in preview_source
                or "ffmpeg" in preview_source.casefold()):
            return 1, (
                f"remote_commit={commit}; Stickmen preview migration contract FAILED: "
                "the preview must use Stickmen directly with no legacy renderer or external media fallback."
            )
        results.append("Stickmen preview no-legacy-renderer/no-provider contract: PASS")
        return 0, (
            f"PASS: exact {branch} snapshot remote_commit={commit}; "
            + "; ".join(results)
            + "; CI-equivalent offline tests only; no provider, production job, "
              "Telegram, Gallery write, upload or public release."
        )
    finally:
        temporary.cleanup()
def run_local_an_pipeline_tests() -> tuple[int, str]:
    temporary, snapshot, commit = materialize_remote_branch_snapshot()
    results = []
    try:
        for script in ("tools/animation_2d_tests.py", "tools/animation_2d_preview.py", "tools/telegram_runtime_tests.py"):
            process = run_bounded(
                [sys.executable, script], cwd=snapshot, timeout=360,
                env=os.environ.copy(),
            )
            output = "\n".join(
                part.strip() for part in (process.stdout or "", process.stderr or "")
                if part and part.strip()
            )
            if process.returncode:
                return process.returncode, (
                    f"remote_commit={commit}; {script} FAILED: " + output[-5000:]
                )
            results.append(script + ": PASS")
            if output:
                results.append(output[-3200:])
        return 0, (
            f"PASS: exact fetched bridge-prep snapshot remote_commit={commit}; "
            + "; ".join(results)
            + "; synthetic/offline only; no provider, production, Telegram, "
              "Gallery, upload or publishing activity."
        )
    finally:
        temporary.cleanup()
def run_remote_contract_tests(scripts: tuple[str, ...], label: str, timeout: int = 360) -> tuple[int, str]:
    temporary, snapshot, commit = materialize_remote_branch_snapshot()
    results = []
    try:
        for script in scripts:
            process = run_bounded(
                [sys.executable, script], cwd=snapshot, timeout=timeout,
            )
            output = "\n".join(
                part.strip() for part in (process.stdout or "", process.stderr or "")
                if part and part.strip()
            )
            if process.returncode:
                return process.returncode, (
                    f"remote_commit={commit}; {label} {script} FAILED: " + output[-6000:]
                )
            results.append(script + ": PASS")
            if output:
                results.append(output[-3000:])
        return 0, (
            f"PASS: exact fetched {BRANCH} snapshot remote_commit={commit}; "
            + "; ".join(results)
            + "; offline regression only; no provider, production, Telegram, "
              "Gallery, upload or publishing activity."
        )
    finally:
        temporary.cleanup()
def admin_code_files() -> list[Path]:
    files: list[Path] = []
    for root in (ROOT / "admin", ROOT / "multibot"):
        if not root.is_dir() or root.is_symlink():
            continue
        for path in root.rglob("*"):
            if path.is_symlink() or not path.is_file():
                continue
            if path.suffix not in {".py", ".json"}:
                continue
            if path == ROOT / "multibot" / "supervisor.py":
                continue
            if "__pycache__" in path.parts or ".git" in path.parts:
                continue
            files.append(path)
    return sorted(files)
def admin_code_fingerprint() -> str:
    digest = hashlib.sha256()
    files = admin_code_files()
    if not files:
        raise AgentError("Admin source inventory is empty; refusing reload.")
    for path in files:
        relative = str(path.relative_to(ROOT)).replace(os.sep, "/")
        body = path.read_bytes()
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(body)
        digest.update(b"\0")
    return digest.hexdigest()
def creator_supervisor_code_fingerprint() -> str:
    path = ROOT / "multibot" / "supervisor.py"
    if path.is_symlink() or not path.is_file():
        raise AgentError("Creator Supervisor source is missing or unsafe.")
    digest = hashlib.sha256()
    digest.update(b"multibot/supervisor.py\0")
    digest.update(path.read_bytes())
    return digest.hexdigest()
def validate_creator_supervisor_source() -> None:
    path = ROOT / "multibot" / "supervisor.py"
    ast.parse(path.read_text(encoding="utf-8"), filename="multibot/supervisor.py")
def validate_admin_sources() -> None:
    for path in admin_code_files():
        body = path.read_text(encoding="utf-8")
        if path.suffix == ".py":
            ast.parse(body, filename=str(path.relative_to(ROOT)))
        elif path.suffix == ".json":
            json.loads(body)
def admin_service_command() -> str | None:
    found = shutil.which("sv")
    if found:
        return found
    prefix = Path(os.environ.get(
        "PREFIX", "/data/data/com.termux/files/usr"
    ))
    candidate = prefix / "bin" / "sv"
    return str(candidate) if candidate.is_file() else None
def admin_service_status(sv: str) -> tuple[bool, int | None, str]:
    result = subprocess.run(
        [sv, "status", ADMIN_SERVICE_NAME],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=12, check=False,
    )
    output = (result.stdout or "").strip()
    match = re.search(r"\(pid\s+(\d+)\)", output)
    running = result.returncode == 0 and output.startswith("run:")
    return running, int(match.group(1)) if match else None, output[:300]
def _reload_pid_changed_after_attempt(pending: dict, running: bool, current_pid: int | None) -> bool:
    """Detect a completed prior reload before retrying a timed-out sv command."""
    try:
        previous_pid = int(pending.get("old_pid"))
    except (AttributeError, TypeError, ValueError):
        return False
    return bool(running and current_pid is not None and int(current_pid) != previous_pid)


def process_admin_code_reload() -> None:
    state = load_state()
    try:
        current = admin_code_fingerprint()
    except Exception as exc:
        print("ADMIN RELOAD INVENTORY ERROR:", type(exc).__name__,
              str(exc)[:180], flush=True)
        return
    baseline = state.get("admin_code_fingerprint")
    first_activation = not isinstance(baseline, str) or not baseline
    pending = state.get("admin_reload_pending")
    if not first_activation and current == baseline:
        if pending:
            state.pop("admin_reload_pending", None)
            save_state(state)
        return
    if not isinstance(pending, dict) or pending.get("fingerprint") != current:
        state["admin_reload_pending"] = {
            "fingerprint": current,
            "detected_at": time.time(),
            "last_attempt_at": 0,
            "initial_activation": first_activation,
        }
        save_state(state)
        print(
            "ADMIN SOURCE UPDATE DETECTED; waiting for a stable deployment.",
            flush=True,
        )
        return
    now = time.time()
    detected_at = float(pending.get("detected_at", now) or now)
    if now - detected_at < ADMIN_RELOAD_STABLE_SECONDS:
        return
    last_attempt = float(pending.get("last_attempt_at", 0) or 0)
    if now - last_attempt < ADMIN_RELOAD_RETRY_SECONDS:
        return
    try:
        validate_admin_sources()
    except Exception as exc:
        pending["last_attempt_at"] = now
        pending["validation_error"] = type(exc).__name__ + ": " + str(exc)[:250]
        state["admin_reload_pending"] = pending
        save_state(state)
        print("ADMIN RELOAD HELD: source validation failed:", pending["validation_error"],
              flush=True)
        return
    sv = admin_service_command()
    if not sv:
        print("ADMIN RELOAD HELD: runit sv command is unavailable.", flush=True)
        return
    running, old_pid, detail = admin_service_status(sv)
    if not running or old_pid is None:
        print("ADMIN RELOAD DEFERRED: Admin service is not confirmed running:",
              detail, flush=True)
        return
    # A prior sv restart can return a timeout even though runit has already
    # relaunched the service. Verify the PID transition before ever restarting
    # it again; otherwise the 180-second retry loop repeatedly kills healthy Admin.
    if _reload_pid_changed_after_attempt(pending, running, old_pid):
        state["admin_code_fingerprint"] = current
        state.pop("admin_reload_pending", None)
        state["admin_last_reload_at"] = int(time.time())
        save_state(state)
        print("ADMIN RELOAD VERIFIED from prior attempt; service PID", old_pid,
              "|", detail[:180], flush=True)
        return
    pending["old_pid"] = old_pid
    pending["last_attempt_at"] = now
    state["admin_reload_pending"] = pending
    save_state(state)
    print("ADMIN SOURCE VALIDATED; requesting graceful runit reload.", flush=True)
    restart_diagnostic = ""
    try:
        try:
            result = subprocess.run(
                [sv, "-w", "30", "restart", ADMIN_SERVICE_NAME],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=40, check=False,
            )
            restart_diagnostic = (result.stdout or "").strip()
            if result.returncode != 0:
                restart_diagnostic = (
                    "sv restart exit=" + str(result.returncode) + ": "
                    + restart_diagnostic[:350]
                )
        except Exception as restart_exc:
            # A timeout is not proof that the restart failed. Continue to the
            # independent runit/PID verification below.
            restart_diagnostic = type(restart_exc).__name__ + ": " + str(restart_exc)[:350]
        deadline = time.monotonic() + 45
        new_pid = None
        status_detail = ""
        while time.monotonic() < deadline:
            running, new_pid, status_detail = admin_service_status(sv)
            if running and new_pid is not None and new_pid != old_pid:
                break
            time.sleep(1)
        else:
            raise AgentError(
                "Admin reload not yet verified; prior PID=" + str(old_pid)
                + "; current status=" + status_detail[:220]
                + "; restart result=" + restart_diagnostic[:350]
            )
    except Exception as exc:
        pending["last_error"] = type(exc).__name__ + ": " + str(exc)[:350]
        state["admin_reload_pending"] = pending
        save_state(state)
        print("ADMIN RELOAD NOT VERIFIED; pending retry:", pending["last_error"],
              flush=True)
        return
    state["admin_code_fingerprint"] = current
    state.pop("admin_reload_pending", None)
    state["admin_last_reload_at"] = int(time.time())
    save_state(state)
    print("ADMIN RELOAD VERIFIED: one running Admin service, PID", new_pid,
          "|", status_detail[:180], flush=True)
def creator_supervisor_service_status(sv: str) -> tuple[bool, int | None, str]:
    result = subprocess.run(
        [sv, "status", CREATOR_SUPERVISOR_SERVICE_NAME],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=12, check=False,
    )
    output = (result.stdout or "").strip()
    match = re.search(r"\(pid\s+(\d+)\)", output)
    running = result.returncode == 0 and output.startswith("run:")
    return running, int(match.group(1)) if match else None, output[:300]
def process_creator_supervisor_reload() -> None:
    state = load_state()
    try:
        current = creator_supervisor_code_fingerprint()
    except Exception as exc:
        print("SUPERVISOR RELOAD INVENTORY ERROR:", type(exc).__name__,
              str(exc)[:180], flush=True)
        return
    baseline = state.get("creator_supervisor_code_fingerprint")
    first_activation = not isinstance(baseline, str) or not baseline
    pending = state.get("creator_supervisor_reload_pending")
    if not first_activation and current == baseline:
        if pending:
            state.pop("creator_supervisor_reload_pending", None)
            save_state(state)
        return
    if not isinstance(pending, dict) or pending.get("fingerprint") != current:
        state["creator_supervisor_reload_pending"] = {
            "fingerprint": current,
            "detected_at": time.time(),
            "last_attempt_at": 0,
            "initial_activation": first_activation,
        }
        save_state(state)
        print("CREATOR SUPERVISOR SOURCE UPDATE DETECTED; waiting for stable deployment.",
              flush=True)
        return
    now = time.time()
    detected_at = float(pending.get("detected_at", now) or now)
    if now - detected_at < ADMIN_RELOAD_STABLE_SECONDS:
        return
    last_attempt = float(pending.get("last_attempt_at", 0) or 0)
    if now - last_attempt < ADMIN_RELOAD_RETRY_SECONDS:
        return
    try:
        validate_creator_supervisor_source()
    except Exception as exc:
        pending["last_attempt_at"] = now
        pending["validation_error"] = type(exc).__name__ + ": " + str(exc)[:250]
        state["creator_supervisor_reload_pending"] = pending
        save_state(state)
        print("CREATOR SUPERVISOR RELOAD HELD: validation failed:",
              pending["validation_error"], flush=True)
        return
    db_path = ROOT / "multibot" / "control.db"
    try:
        with sqlite3.connect(str(db_path), timeout=10) as db:
            mode_row = db.execute(
                "SELECT mode FROM system_state WHERE id=1"
            ).fetchone()
            active = db.execute("""
                SELECT creator_id,job_id,work_phase
                FROM standalone_quota_usage
                WHERE work_active=1 AND (
                    work_phase IS NULL
                    OR work_phase!='trend_discovery'
                    OR work_heartbeat IS NULL
                    OR work_heartbeat>=?
                )
                ORDER BY creator_id,job_id
            """, (now - 1200,)).fetchall()
    except Exception as exc:
        print("CREATOR SUPERVISOR RELOAD HELD: cannot verify active work:",
              type(exc).__name__, str(exc)[:180], flush=True)
        return
    mode = mode_row[0] if mode_row else "unknown"
    if mode != "normal":
        print("CREATOR SUPERVISOR RELOAD HELD: system mode is", mode, flush=True)
        return
    if active:
        details = ", ".join(
            f"{row[0]}:{row[1]}:{row[2] or 'unknown'}" for row in active
        )
        print("CREATOR SUPERVISOR RELOAD HELD: waiting for active work to drain:",
              details[:300], flush=True)
        return
    sv = admin_service_command()
    if not sv:
        print("CREATOR SUPERVISOR RELOAD HELD: runit sv command is unavailable.",
              flush=True)
        return
    running, old_pid, detail = creator_supervisor_service_status(sv)
    if not running or old_pid is None:
        print("CREATOR SUPERVISOR RELOAD DEFERRED: service is not confirmed running:",
              detail, flush=True)
        return
    # As with Admin, a nonzero sv response may arrive after runit has already
    # relaunched the Supervisor. Confirm the prior PID transition before retry.
    if _reload_pid_changed_after_attempt(pending, running, old_pid):
        state["creator_supervisor_code_fingerprint"] = current
        state.pop("creator_supervisor_reload_pending", None)
        state["creator_supervisor_last_reload_at"] = int(time.time())
        save_state(state)
        print("CREATOR SUPERVISOR RELOAD VERIFIED from prior attempt; PID", old_pid,
              "|", detail[:180], flush=True)
        return
    pending["old_pid"] = old_pid
    pending["last_attempt_at"] = now
    state["creator_supervisor_reload_pending"] = pending
    save_state(state)
    print("CREATOR SUPERVISOR SOURCE VALIDATED; requesting drain-safe runit reload.",
          flush=True)
    restart_diagnostic = ""
    try:
        try:
            result = subprocess.run(
                [sv, "-w", "30", "restart", CREATOR_SUPERVISOR_SERVICE_NAME],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=40, check=False,
            )
            restart_diagnostic = (result.stdout or "").strip()
            if result.returncode != 0:
                restart_diagnostic = (
                    "sv restart exit=" + str(result.returncode) + ": "
                    + restart_diagnostic[:350]
                )
        except Exception as restart_exc:
            # A timeout is not proof that the restart failed; verify independently.
            restart_diagnostic = type(restart_exc).__name__ + ": " + str(restart_exc)[:350]
        deadline = time.monotonic() + 60
        new_pid = None
        status_detail = ""
        while time.monotonic() < deadline:
            running, new_pid, status_detail = creator_supervisor_service_status(sv)
            if running and new_pid is not None and new_pid != old_pid:
                break
            time.sleep(1)
        else:
            raise AgentError(
                "Creator Supervisor reload not yet verified; prior PID=" + str(old_pid)
                + "; current status=" + status_detail[:220]
                + "; restart result=" + restart_diagnostic[:350]
            )
    except Exception as exc:
        pending["last_error"] = type(exc).__name__ + ": " + str(exc)[:350]
        state["creator_supervisor_reload_pending"] = pending
        save_state(state)
        print("CREATOR SUPERVISOR RELOAD NOT VERIFIED; pending retry:",
              pending["last_error"], flush=True)
        return
    state["creator_supervisor_code_fingerprint"] = current
    state.pop("creator_supervisor_reload_pending", None)
    state["creator_supervisor_last_reload_at"] = int(time.time())
    save_state(state)
    print("CREATOR SUPERVISOR RELOAD VERIFIED: new PID", new_pid,
          "|", status_detail[:180], flush=True)
def load_state() -> dict:
    with _REQUEST_STATE_LOCK:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        try:
            value = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
        except (OSError, json.JSONDecodeError):
            return {}
def save_state(state: dict) -> None:
    with _REQUEST_STATE_LOCK:
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        current = {}
        try:
            loaded = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                current = loaded
        except (OSError, json.JSONDecodeError):
            pass
        merged = dict(current)
        merged.update(state)
        old_statuses = current.get("request_statuses")
        new_statuses = state.get("request_statuses")
        if isinstance(old_statuses, dict) or isinstance(new_statuses, dict):
            statuses = dict(old_statuses) if isinstance(old_statuses, dict) else {}
            if isinstance(new_statuses, dict):
                for request_id, record in new_statuses.items():
                    previous = statuses.get(request_id)
                    if not isinstance(previous, dict) or not isinstance(record, dict):
                        statuses[request_id] = record
                        continue
                    if str(record.get("updated_at", "")) >= str(previous.get("updated_at", "")):
                        statuses[request_id] = record
            statuses = dict(sorted(
                statuses.items(),
                key=lambda item: str(item[1].get("updated_at", ""))
                if isinstance(item[1], dict) else ""
            )[-1000:])
            merged["request_statuses"] = statuses
            latest = max(
                ((request_id, record) for request_id, record in statuses.items()
                 if isinstance(record, dict)),
                key=lambda item: str(item[1].get("updated_at", "")),
                default=None,
            )
            if latest:
                merged["last_request_id"] = latest[0]
                merged["last_status"] = latest[1].get("status", "")
        tmp = STATE_DIR / ("state-" + str(os.getpid()) + "-" + str(threading.get_ident()) + ".tmp")
        tmp.write_text(json.dumps(merged, sort_keys=True), encoding="utf-8")
        os.replace(tmp, STATE_FILE)
def update_request_state(request_id: str, status: str, detail: str = "") -> None:
    with _REQUEST_STATE_LOCK:
        state = load_state()
        statuses = state.get("request_statuses")
        if not isinstance(statuses, dict):
            statuses = {}
        statuses[request_id] = {"status": status, "updated_at": datetime.now(timezone.utc).isoformat(), "detail": str(detail)[:300]}
        state["request_statuses"] = statuses
        state["last_request_id"] = request_id
        state["last_status"] = status
        save_state(state)
def sync_branch() -> None:
    for attempt in range(4):
        fetch_branch()
        try:
            run_git("rebase", f"origin/{BRANCH}", timeout=180)
        except AgentError:
            subprocess.run(["git", "rebase", "--abort"], cwd=ROOT,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           check=False)
            raise
        push = run_bounded(
            ["git", "push", "origin", f"HEAD:{BRANCH}"], cwd=ROOT,
            env=push_env(), text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=180,
        )
        if push.returncode == 0:
            return
        output = push.stdout.strip()
        retryable = any(term in output.lower() for term in
                        ("non-fast-forward", "fetch first", "rejected"))
        if not retryable or attempt == 3:
            raise AgentError(output[:1200] or "Git push failed")
    raise AgentError("Git sync could not converge after four safe attempts")
def read_request(request_path: str = REQUEST) -> dict | None:
    if request_path != REQUEST and not re.fullmatch(re.escape(REQUEST_QUEUE) + r"/[A-Za-z0-9_-]{8,64}\.json", request_path):
        raise AgentError("Request path is outside the immutable queue namespace.")
    try:
        raw = run_git("show", f"origin/{BRANCH}:{request_path}")
    except AgentError as exc:
        if "does not exist" in str(exc).lower() or "path" in str(exc).lower():
            return None
        raise
    if len(raw.encode("utf-8")) > MAX_REQUEST_BYTES:
        raise AgentError("Request manifest exceeds size limit")
    try:
        req = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise AgentError(f"Request JSON invalid at line {exc.lineno}") from exc
    if not isinstance(req, dict):
        raise AgentError("Request must be a JSON object")
    base = {"schema_version", "request_id", "action"}
    action = req.get("action")
    expected = base | ({"changes"} if action == "apply_changes" else set())
    if action == "apply_changes" and "owner_authorized" in req:
        expected.add("owner_authorized")
        if req["owner_authorized"] is not True:
            raise AgentError("Optional source-sync authorization must be true when supplied.")
    owner_gated_actions = {
        "clear_creator_error_logs", "restart_creator_supervisor",
        "start_creator_replacements", "end_to_end_test", "pipeline_test", "how_provider_smoke_test",
        "rename_creator_display", "reconcile_stale_reservation", "reconcile_stale_runtime_activity",
        "pause_creator", "resume_creator", "gallery_hide_mythveil", "gallery_republish_agnes_test", "delete_creator2_failed_script_jobs",
        "gallery_write_base64", "gallery_publish_inbox", "gallery_copy_existing", "test_pipeline",
        "phonon_audio_to_downloads", "phonon_audio_make_mp3",
        "provider_fallback_patch",
        "patch_how_whatif_creator", "patch_how_whatif_docs",
        "patch_how_whatif_renderer", "patch_creator_bot", "rollback_change", "phonon_cpu_probe", "candidate_browser_setup", "tool_manager_install",
        "legacy_cleanup", "storage_audit",
        "zeroclaw_runtime_check", "openfilm_runtime_check", "restore_agent_admin_supervision", "restart_admin_supervised", "admin_telegram_health_check", "admin_post_restart_audit",
    }
    if action in owner_gated_actions:
        expected.add("owner_authorized")
    if action in {"inspect_e2e_report", "inspect_job_artifacts"}:
        expected.add("job_id")
    if action == "pipeline_test":
        expected.update({"mode", "stage"})
        if "gallery" in req:
            expected.add("gallery")
        if req.get("mode") != "St":
            raise AgentError("Isolated pipeline test mode must be St; retired Agnes and unready Director lanes are not test-dispatched.")
        if req.get("stage") not in {"render", "whole"}:
            raise AgentError("StickStage isolated pipeline tests support render or whole only.")
        if "gallery" in req and not isinstance(req.get("gallery"), bool):
            raise AgentError("Pipeline test gallery option must be boolean.")
    if action == "inspect_source_file":
        expected.update({"path", "remote_content"})
    if action == "verify_jarvis_event":
        expected.update({"event_id", "owner_authorized"})
        if req.get("owner_authorized") is not True:
            raise AgentError("Jarvis event verification requires explicit owner authorization.")
        if not isinstance(req.get("event_id"), str) or not re.fullmatch(r"GDN-[A-Za-z0-9_-]{8,64}", req["event_id"]):
            raise AgentError("Invalid Jarvis event ID.")
    if action == "audio_diagnostic":
        expected.add("job_id")
    if action == "gallery_write_base64":
        expected |= {"filename", "video_base64", "sha256", "byte_count"}
    if action == "rename_creator_display":
        expected |= {"creator_id", "display_name"}
    if action in {"reconcile_stale_reservation", "reconcile_stale_runtime_activity", "pause_creator", "resume_creator"}:
        expected.add("creator_id") if action not in {"reconcile_stale_reservation", "reconcile_stale_runtime_activity"} else expected.update({"creator_id", "job_id"})
    if action == "reconcile_stale_runtime_activity" and (req.get("creator_id") != "mythveil_creator" or not isinstance(req.get("job_id"), str) or not re.fullmatch(r"runtime:mythveil_creator:standard_script_recovery:[0-9a-f]{32}", req["job_id"])):
        raise AgentError("Runtime lease identity does not match the authorized stale recovery target.")
    if action == "rollback_change":
        expected.add("change_id")
        if not isinstance(req.get("change_id"), str) or not re.fullmatch(r"[0-9a-f]{40}", req["change_id"]):
            raise AgentError("Rollback requires the exact 40-character change ID.")
    if action == "apply_changes" and "conflict_policy" in req:
        expected.add("conflict_policy")
        if req["conflict_policy"] not in {"merge", "backup_then_replace"}:
            raise AgentError("Unsupported conflict policy")
    if set(req) != expected or req.get("schema_version") != 1:
        missing = sorted(expected - set(req))
        unexpected = sorted(set(req) - expected)
        raise AgentError(
            "Request schema mismatch: missing=" + repr(missing)
            + ", unexpected=" + repr(unexpected)
            + ", schema_version=" + repr(req.get("schema_version"))
        )
    if action in owner_gated_actions and req.get("owner_authorized") is not True:
        raise AgentError("This action requires explicit owner authorization.")
    if action == "audio_diagnostic" and (
        not isinstance(req.get("job_id"), str)
        or not re.fullmatch(r"mv_\d{8}_\d{6}_\d{6}", req["job_id"])
    ):
        raise AgentError("Invalid audio diagnostic job ID.")
    if action in {"inspect_e2e_report", "inspect_job_artifacts"} and (
        not isinstance(req.get("job_id"), str)
        or not re.fullmatch(r"mv_\d{8}_\d{6}_\d{6}", req["job_id"])
    ):
        raise AgentError("Invalid job ID for read-only inspection.")
    if action == "gallery_write_base64":
        if (not isinstance(req.get("filename"), str)
                or not re.fullmatch(r"Mythveil-[A-Za-z0-9_-]{1,64}[.]mp4", req["filename"])
                or not isinstance(req.get("video_base64"), str)
                or len(req["video_base64"]) > 470_000
                or not isinstance(req.get("sha256"), str)
                or not re.fullmatch(r"[0-9a-f]{64}", req["sha256"])
                or not isinstance(req.get("byte_count"), int)
                or req["byte_count"] < 1 or req["byte_count"] > 350_000):
            raise AgentError("Invalid Gallery video payload metadata")
    if action == "reconcile_stale_reservation" and (
        not isinstance(req.get("creator_id"), str)
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", req["creator_id"])
        or not isinstance(req.get("job_id"), str)
        or not re.fullmatch(r"mv_[A-Za-z0-9_-]{8,64}", req["job_id"])
    ):
        raise AgentError("Invalid creator/job identity for stale reconciliation")
    if action in {"pause_creator", "resume_creator"} and (
        not isinstance(req.get("creator_id"), str)
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", req["creator_id"])
    ):
        raise AgentError("Invalid Creator ID for lifecycle pause/resume.")
    if action == "rename_creator_display" and (
        not isinstance(req.get("creator_id"), str)
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", req["creator_id"])
        or not isinstance(req.get("display_name"), str)
        or not re.fullmatch(r"[A-Za-z][A-Za-z0-9 _-]{0,39}", req["display_name"].strip())
    ):
        raise AgentError("Invalid Creator ID or display name for rename")
    if not isinstance(req.get("request_id"), str) or not re.fullmatch(r"[a-zA-Z0-9_-]{8,64}", req["request_id"]):
        raise AgentError("Invalid request ID")
    if action not in {"inspect_creator_replacement_jobs", "delete_creator2_failed_script_jobs", "legacy_cleanup", "delete_named_incident_records", "clear_creator_error_logs", "status", "fast_forward_git_metadata", "syntax_check", "offline_regression", "candidate_browser_setup", "tool_manager_audit", "tool_manager_install", "animation_test", "an_pipeline_test", "jarvis_operations_test", "animation_preview", "provider_fallback_patch", "patch_how_whatif_creator", "patch_how_whatif_docs", "patch_how_whatif_renderer", "how_whatif_test", "ai_pipeline_test", "inspect_creator_integration", "inspect_android_candidates", "inspect_runtime", "inspect_why_idea_failure", "jarvis_runtime_check", "jarvis_self_test", "jarvis_cloud_smoke", "agnes_runtime_check", "agnes_source_check", "agnes_adapter_test", "phonon_cpu_probe", "audio_diagnostic", "patch_creator_bot", "end_to_end_test", "how_provider_smoke_test", "inspect_e2e_report", "inspect_job_artifacts", "inspect_source_file", "verify_jarvis_event", "apply_changes", "test_pipeline", "pipeline_test", "pr_offline_test", "publish_local_sources", "self_test", "delete_ai_ani_temp_clone", "sync_manual_copy", "rename_creator_display", "reconcile_stale_reservation", "reconcile_stale_runtime_activity", "pause_creator", "resume_creator", "restart_creator_supervisor", "restore_agent_admin_supervision", "gallery_hide_mythveil", "gallery_write_base64", "gallery_publish_inbox", "gallery_copy_existing", "gallery_republish_agnes_test", "phonon_audio_to_downloads", "phonon_audio_make_mp3", "start_creator_replacements", "zeroclaw_runtime_check", "openfilm_runtime_check", "restart_admin_supervised", "admin_telegram_health_check", "admin_post_restart_audit", "storage_audit"}:
        raise AgentError("Action is not allowlisted")
    if request_path != REQUEST and req["request_id"] != Path(request_path).stem:
        raise AgentError("Queued request ID does not match its immutable filename.")
    return req
def _report_rejected_queue_entry(request_path: str, reason: str) -> None:
    # Queue entries are immutable. Persist one terminal, request-specific report
    # so malformed input is visible without being redispatched on every poll.
    match = re.fullmatch(re.escape(REQUEST_QUEUE) + r"/([A-Za-z0-9_-]{8,64})\.json", request_path)
    request_id = match.group(1) if match else "invalid-" + hashlib.sha256(request_path.encode("utf-8")).hexdigest()[:24]
    state = load_state()
    statuses = state.get("request_statuses", {})
    record = statuses.get(request_id, {}) if isinstance(statuses, dict) else {}
    if isinstance(record, dict) and record.get("status") in {"failed", "blocked", "passed", "report_storage_failed"}:
        return
    action = "invalid_manifest"
    summary = ("Rejected queued entry " + request_path + ": "
               + type(reason).__name__ + ": " + str(reason)[:900])
    report_req = {"request_id": request_id, "action": action}
    try:
        publish_report(report_req, 1, summary, "failed")
        update_request_state(request_id, "failed", summary)
        print("Rejected queued request; failure report published:", request_id,
              summary[:260], flush=True)
    except Exception as exc:
        detail = "Could not publish rejected-request report: " + type(exc).__name__ + ": " + str(exc)[:220]
        try:
            update_request_state(request_id, "report_pending", detail)
        except Exception as state_exc:
            print("CRITICAL: rejected queue entry has no published report or local state:",
                  request_id, type(state_exc).__name__, str(state_exc)[:180], flush=True)
        print("CRITICAL: rejected queue entry report delivery failed:",
              request_id, detail, flush=True)

def _request_worker_still_active(action: str) -> bool:
    """Fail closed while an exact isolated test child or its snapshot is still active."""
    with _REQUEST_FUTURES_LOCK:
        if any(
            not future.done() and _REQUEST_FUTURE_ACTIONS.get(request_id) == action
            for request_id, future in _REQUEST_FUTURES.items()
        ):
            return True
    proc_root = Path("/proc")
    try:
        entries = [item for item in proc_root.iterdir() if item.name.isdigit()]
    except OSError:
        return True
    current_uid = os.getuid()
    for entry in entries:
        try:
            if entry.stat().st_uid != current_uid:
                continue
            raw = (entry / "cmdline").read_bytes()
            if not raw:
                continue
            argv = [part.decode("utf-8", "replace") for part in raw.split(bytes([0])) if part]
            command = " ".join(argv)
            if action == "pipeline_test":
                if ("run_end_to_end_test.py" in command
                        and "--pipeline-test" in argv):
                    return True
                if "runtime/pipeline_tests" in command:
                    return True
            elif action in {"pr_offline_test", "syntax_check"}:
                cwd = os.readlink(entry / "cwd")
                if ".cache/mythveil-agent/branch-snapshot-" in cwd:
                    return True
                if cwd == str(ROOT) and argv and Path(argv[0]).name == "git":
                    return True
        except ProcessLookupError:
            continue
        except OSError:
            # An unreadable current-user process makes absence unprovable.
            return True
    return False


def _stale_running_report(report: dict, request_id: str) -> str | None:
    """Expire only long-running isolated test reports after their worker is gone."""
    action = report.get("action")
    limits = {"pipeline_test": 3600, "syntax_check": 1800, "pr_offline_test": 21600}
    limit = limits.get(action)
    if limit is None:
        return None
    try:
        checked = datetime.fromisoformat(
            str(report.get("checked_at") or "").replace("Z", "+00:00")
        )
        if checked.tzinfo is None:
            checked = checked.replace(tzinfo=timezone.utc)
        age = time.time() - checked.timestamp()
    except (TypeError, ValueError, OverflowError):
        return None
    if age <= limit or _request_worker_still_active(action):
        return None
    return (
        "Recovered stale running test request after "
        + str(int(age)) + " seconds: its safety timeout window expired and "
        "no matching worker process remains. Marked failed without replay; "
        "a new request is required for another attempt."
    )


def remote_request_report_status(request_id: str) -> tuple[str | None, str]:
    """Read the durable GitHub report so lost local state cannot replay a request."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", request_id):
        raise AgentError("Invalid request ID for durable report lookup.")
    report_path = REQUEST_REPORTS + "/" + request_id + ".json"
    try:
        raw = run_git("show", f"origin/{BRANCH}:{report_path}")
    except AgentError as exc:
        detail = str(exc).casefold()
        if "does not exist" in detail or "path" in detail:
            return None, ""
        raise
    try:
        report = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise AgentError("Durable request report is invalid JSON: " + request_id) from exc
    if not isinstance(report, dict) or report.get("request_id") != request_id:
        raise AgentError("Durable request report identity mismatch: " + request_id)
    status = report.get("status")
    summary = report.get("summary", "")
    if status == "running":
        stale = _stale_running_report(report, request_id)
        if stale:
            return "stale_running", stale
    return (status if isinstance(status, str) else None,
            str(summary)[:300] if isinstance(summary, str) else "")

def archive_terminal_queue_manifests(request_ids: list[str]) -> int:
    """Archive a bounded batch of manifests whose durable terminal reports already exist."""
    ids = sorted({rid for rid in request_ids if isinstance(rid, str)
                  and re.fullmatch(r"[A-Za-z0-9_-]{8,64}", rid)})[:MAX_QUEUE_ARCHIVE_BATCH]
    if not ids:
        return 0
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    index_path = STATE_DIR / ("queue-archive-index-" + str(os.getpid()) + "-" + uuid.uuid4().hex)
    env = os.environ.copy()
    env["GIT_INDEX_FILE"] = str(index_path)

    def git_isolated(*args: str) -> str:
        p = subprocess.run(["git", *args], cwd=ROOT, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if p.returncode:
            raise AgentError((p.stderr or p.stdout).decode("utf-8", "replace")[:1200])
        return p.stdout.decode("utf-8", "replace").strip()

    try:
        for attempt in range(4):
            fetch_branch()
            parent = run_git("rev-parse", f"origin/{BRANCH}")
            git_isolated("read-tree", parent)
            moved = 0
            for request_id in ids:
                if _stage_terminal_queue_archive(request_id, parent, git_isolated):
                    moved += 1
            if not moved:
                return 0
            tree = git_isolated("write-tree")
            commit = git_isolated("commit-tree", tree, "-p", parent,
                                  "-m", "Archive " + str(moved) + " terminal queue requests")
            push = run_bounded(
                ["git", "push", "origin", commit + ":refs/heads/" + BRANCH],
                cwd=ROOT, env=push_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=180,
            )
            if push.returncode == 0:
                return moved
            if attempt == 3 or not any(term in push.stdout.lower()
                                       for term in ("non-fast-forward", "fetch first", "rejected")):
                raise AgentError(push.stdout.strip()[:1200] or "Queue archive push failed")
        raise AgentError("Queue archive could not converge after four safe attempts")
    finally:
        try:
            index_path.unlink()
        except FileNotFoundError:
            pass


def read_requests() -> list[dict]:
    requests: list[dict] = []
    # Durable reports are authoritative for both the legacy single-request
    # slot and the immutable queue. A historical next.json must not be replayed
    # forever after its report is already terminal or currently running.
    terminal = {"passed", "failed", "blocked", "report_storage_failed", "invalid_manifest"}
    legacy = read_request(REQUEST)
    if legacy:
        legacy_id = legacy["request_id"]
        legacy_status, legacy_summary = remote_request_report_status(legacy_id)
        if legacy_status == "stale_running":
            publish_report(legacy, 124, legacy_summary, "failed")
            update_request_state(legacy_id, "failed", legacy_summary)
        elif legacy_status in terminal or legacy_status == "running":
            update_request_state(legacy_id, legacy_status, legacy_summary)
        else:
            requests.append(legacy)
    paths = run_git("ls-tree", "-r", "--name-only", f"origin/{BRANCH}", "--", REQUEST_QUEUE).splitlines()
    terminal_ids: list[str] = []
    if len(paths) > MAX_QUEUE_SCAN_ENTRIES:
        raise AgentError("Active request queue exceeds " + str(MAX_QUEUE_SCAN_ENTRIES) + " entries; refusing an unbounded scan.")
    for request_path in sorted(paths):
        if not re.fullmatch(re.escape(REQUEST_QUEUE) + r"/[A-Za-z0-9_-]{8,64}\.json", request_path):
            _report_rejected_queue_entry(request_path, "Queue filename does not match the immutable request ID format.")
            continue
        request_id = Path(request_path).stem
        try:
            remote_status, remote_summary = remote_request_report_status(request_id)
        except AgentError as exc:
            raise AgentError("Could not reconcile queued request " + request_id + ": " + str(exc)) from exc
        if remote_status == "stale_running":
            req = read_request(request_path)
            if req:
                publish_report(req, 124, remote_summary, "failed")
                update_request_state(request_id, "failed", remote_summary)
            terminal_ids.append(request_id)
            continue
        if remote_status in terminal or remote_status == "running":
            update_request_state(request_id, remote_status, remote_summary)
            if remote_status in terminal:
                terminal_ids.append(request_id)
            continue
        try:
            req = read_request(request_path)
        except AgentError as exc:
            _report_rejected_queue_entry(request_path, str(exc))
            continue
        if req:
            requests.append(req)
    if terminal_ids:
        try:
            archived = archive_terminal_queue_manifests(
                terminal_ids[:MAX_QUEUE_ARCHIVE_BATCH]
            )
            if archived:
                print("Archived or quarantined terminal queue manifests:", archived, flush=True)
        except Exception as exc:
            # The durable report still prevents replay. Retain the active
            # manifest if archival cannot be committed and retry next poll.
            print("Terminal queue archival deferred:", type(exc).__name__, str(exc)[:240], flush=True)
    unique: dict[str, dict] = {}
    for req in requests:
        if req["request_id"] in unique and unique[req["request_id"]] != req:
            raise AgentError("Duplicate request ID has conflicting payloads: " + req["request_id"])
        unique[req["request_id"]] = req
    return list(unique.values())
def apply_changes(changes: list, conflict_policy: str = "merge") -> str:
    if not isinstance(changes, list) or not changes or len(changes) > MAX_FILES:
        raise AgentError("Changes must contain 1 to 12 files")
    if conflict_policy not in {"merge", "backup_then_replace"}:
        raise AgentError("Unsupported conflict policy")
    seen: set[str] = set()
    prepared: list[tuple[str, Path, str]] = []
    for item in changes:
        if not isinstance(item, dict) or set(item) != {"path", "content"}:
            raise AgentError("Each change must contain exactly path and content")
        rel = item["path"]
        target = safe_path(rel)
        if rel in seen:
            raise AgentError(f"Duplicate path: {rel}")
        seen.add(rel)
        validate_text(rel, item["content"])
        prepared.append((rel, target, item["content"]))
    fetch_branch()
    merge_base = run_git("merge-base", "HEAD", f"origin/{BRANCH}")
    clean: list[tuple[str, Path, str]] = []
    preserved: list[str] = []
    backed_up: list[str] = []
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    backup_root = STATE_DIR / "backups" / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + str(os.getpid()))
    for rel, target, incoming in prepared:
        check = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=all", "--", rel],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, check=False
        )
        if check.returncode != 0:
            raise AgentError("Could not safely inspect local changes for " + rel)
        if not check.stdout.strip():
            clean.append((rel, target, incoming))
            continue
        if conflict_policy == "backup_then_replace":
            if not target.is_file() or target.is_symlink():
                preserved.append(rel + " (local path is not a regular file)")
                continue
            local_bytes = target.read_bytes()
            backup = backup_root / rel
            backup.parent.mkdir(parents=True, exist_ok=True)
            backup.write_bytes(local_bytes)
            if backup.read_bytes() != local_bytes:
                raise AgentError("Local backup verification failed for " + rel)
            backed_up.append(str(backup))
            staged = subprocess.run(
                ["git", "show", ":" + rel], cwd=ROOT,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False
            )
            if staged.returncode == 0 and staged.stdout != local_bytes:
                staged_backup = backup.with_name(backup.name + ".staged")
                staged_backup.write_bytes(staged.stdout)
                if staged_backup.read_bytes() != staged.stdout:
                    raise AgentError("Staged backup verification failed for " + rel)
                backed_up.append(str(staged_backup))
            clean.append((rel, target, incoming))
            continue
        if not target.is_file() or target.is_symlink():
            preserved.append(rel + " (untracked or missing local file)")
            continue
        try:
            base = run_git("show", f"{merge_base}:{rel}")
            local = target.read_text(encoding="utf-8")
        except (AgentError, OSError, UnicodeError):
            preserved.append(rel + " (merge base unavailable)")
            continue
        base_path = STATE_DIR / ("base-" + str(os.getpid()))
        local_path = STATE_DIR / ("local-" + str(os.getpid()))
        incoming_path = STATE_DIR / ("incoming-" + str(os.getpid()))
        try:
            base_path.write_text(base, encoding="utf-8")
            local_path.write_text(local, encoding="utf-8")
            incoming_path.write_text(incoming, encoding="utf-8")
            merge = subprocess.run(
                ["git", "merge-file", "-p", str(local_path),
                 str(base_path), str(incoming_path)],
                cwd=ROOT, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=False
            )
        finally:
            for temp in (base_path, local_path, incoming_path):
                try: temp.unlink()
                except FileNotFoundError: pass
        if merge.returncode != 0:
            preserved.append(rel + " (merge conflict; local version preserved)")
            continue
        merged = merge.stdout
        validate_text(rel, merged)
        clean.append((rel, target, merged))
    if not clean:
        return "Blocked safely: no files could be merged without conflict; local files were preserved: " + ", ".join(preserved)
    for rel, target, body in clean:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".agent-tmp")
        tmp.write_text(body, encoding="utf-8")
        os.replace(tmp, target)
    for rel, target, _ in clean:
        validate_text(rel, target.read_text(encoding="utf-8"))
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    index_path = STATE_DIR / ("apply-index-" + str(os.getpid()))
    env = os.environ.copy()
    env["GIT_INDEX_FILE"] = str(index_path)
    def git_isolated(*args: str, input_bytes: bytes | None = None) -> str:
        p = subprocess.run(["git", *args], cwd=ROOT, env=env, input=input_bytes,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if p.returncode:
            raise AgentError((p.stderr or p.stdout).decode("utf-8", "replace")[:1200])
        return p.stdout.decode("utf-8", "replace").strip()
    try:
        committed = False
        for attempt in range(4):
            fetch_branch()
            parent = run_git("rev-parse", f"origin/{BRANCH}")
            git_isolated("read-tree", parent)
            for rel, _, body in clean:
                blob = git_isolated("hash-object", "-w", "--stdin",
                                    input_bytes=body.encode("utf-8"))
                git_isolated("update-index", "--add", "--cacheinfo",
                             "100644," + blob + "," + rel)
            tree = git_isolated("write-tree")
            commit = git_isolated("commit-tree", tree, "-p", parent,
                                  "-m", "Mythveil agent: apply conflict-safe approved changes")
            push = run_bounded(
                ["git", "push", "origin", commit + ":refs/heads/" + BRANCH],
                cwd=ROOT, env=push_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=180,
            )
            if push.returncode == 0:
                committed = True
                break
            if attempt == 3 or not any(term in push.stdout.lower()
                                       for term in ("non-fast-forward", "fetch first", "rejected")):
                raise AgentError(push.stdout.strip()[:1200] or "Safe development push failed")
        if not committed:
            raise AgentError("Safe development push could not converge after four attempts")
    finally:
        try:
            index_path.unlink()
        except FileNotFoundError:
            pass
    applied = [rel for rel, _, _ in clean]
    if "tools/mythveil_agent.py" in applied:
        _AGENT_RELOAD_PENDING.set()
        print("APPLY-CHANGES installed validated Agent update; reload deferred until all request workers finish.", flush=True)
    summary = "change_id=" + commit + "; safely applied and committed " + str(len(applied)) + " file(s): " + ", ".join(applied)
    if backed_up:
        summary += ". Verified local backups created before replacement: " + ", ".join(backed_up)
    if preserved:
        summary += ". Preserved local user edits; not overwritten: " + ", ".join(preserved)
    return summary
def rollback_change(change_id: str) -> tuple[int, str]:
    """Rollback one Agent apply_changes commit only if every affected file is unchanged since it."""
    if not isinstance(change_id, str) or not re.fullmatch(r"[0-9a-f]{40}", change_id):
        raise AgentError("Rollback requires the exact 40-character change ID.")

    def tree_entry(revision: str, rel: str):
        raw = run_git("ls-tree", revision, "--", rel)
        if not raw:
            return None
        first, _, _ = raw.partition("\t")
        fields = first.split()
        if len(fields) != 3 or fields[1] != "blob":
            raise AgentError("Rollback encountered a non-regular Git tree entry: " + rel)
        return fields[0], fields[2]

    fetch_branch()
    for attempt in range(4):
        head = run_git("rev-parse", f"origin/{BRANCH}")
        try:
            run_git("merge-base", "--is-ancestor", change_id, head)
        except AgentError as exc:
            raise AgentError("Rollback change is not an ancestor of the current development branch.") from exc
        parents = run_git("show", "-s", "--format=%P", change_id).split()
        message = run_git("show", "-s", "--format=%s", change_id)
        if len(parents) != 1 or message != "Mythveil agent: apply conflict-safe approved changes":
            raise AgentError("Change ID is not a single-parent Agent apply_changes commit.")
        parent = parents[0]
        paths = run_git("diff-tree", "--no-commit-id", "--name-only", "-r", change_id).splitlines()
        if not paths or len(paths) > MAX_FILES:
            raise AgentError("Rollback change has no supported file set or exceeds the 12-file safety bound.")
        entries = []
        conflicts = []
        for rel in paths:
            if rel not in WRITABLE_FILES:
                raise AgentError("Rollback blocked: change includes a path outside the Agent writable allowlist: " + rel)
            safe_path(rel)
            before = tree_entry(parent, rel)
            after = tree_entry(change_id, rel)
            current = tree_entry(head, rel)
            if before is not None and before[0] not in {"100644", "100755"}:
                raise AgentError("Rollback blocked: original file mode is not a regular text file: " + rel)
            if after is None or after[0] not in {"100644", "100755"} or current != after:
                conflicts.append(rel)
            entries.append((rel, before, after))
        if conflicts:
            raise AgentError("Rollback conflict; current files differ from the recorded change, so nothing was changed: "
                             + ", ".join(conflicts[:12]))
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        index_path = STATE_DIR / ("rollback-index-" + str(os.getpid()) + "-" + uuid.uuid4().hex)
        env = os.environ.copy()
        env["GIT_INDEX_FILE"] = str(index_path)
        def git_isolated(*args: str) -> str:
            p = subprocess.run(["git", *args], cwd=ROOT, env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
            if p.returncode:
                raise AgentError((p.stderr or p.stdout).decode("utf-8", "replace")[:1200])
            return p.stdout.decode("utf-8", "replace").strip()
        try:
            git_isolated("read-tree", head)
            for rel, before, _after in entries:
                if before is None:
                    git_isolated("update-index", "--force-remove", rel)
                else:
                    mode, blob = before
                    git_isolated("update-index", "--add", "--cacheinfo",
                                 mode + "," + blob + "," + rel)
            tree = git_isolated("write-tree")
            rollback_commit = git_isolated(
                "commit-tree", tree, "-p", head,
                "-m", "Mythveil agent: rollback " + change_id
            )
            push = run_bounded(
                ["git", "push", "origin", rollback_commit + ":refs/heads/" + BRANCH],
                cwd=ROOT, env=push_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=180,
            )
            if push.returncode == 0:
                return 0, ("Safely rolled back change_id=" + change_id
                           + "; rollback_commit=" + rollback_commit
                           + "; restored_files=" + str(len(entries))
                           + "; no unrelated files were changed.")
            if attempt == 3 or not any(term in push.stdout.lower()
                                       for term in ("non-fast-forward", "fetch first", "rejected")):
                raise AgentError(push.stdout.strip()[:1200] or "Rollback push failed")
        finally:
            try:
                index_path.unlink()
            except FileNotFoundError:
                pass
    raise AgentError("Rollback could not converge after four safe attempts.")


def publish_local_sources() -> str:
    roots = ("admin", "creator", "tests", "manuals")
    allowed_suffixes = {".py", ".md", ".json", ".toml", ".yaml", ".yml", ".sh", ".ini", ".cfg"}
    denied_names = {".git", "__pycache__", "backups", "backup", "archive", "secrets", "secret", "tokens", "credentials", "private", "runtime", "data", "logs", "models", "storage", "videos", "audio", "jobs", "state"}
    denied_fragments = ("before_", ".before", ".bak", ".backup", ".old", ".tmp")
    secret_assignment = re.compile(r'''(?im)^\s*(?:BOT_TOKEN|TELEGRAM_BOT_TOKEN|API_KEY|CLOUDFLARE_TOKEN|YOUTUBE_CLIENT_SECRET|ACCESS_TOKEN|REFRESH_TOKEN|CLIENT_SECRET|PASSWORD|PRIVATE_KEY|SECRET_KEY)\s*[:=]\s*['"][^'"]{8,}['"]''')
    selected = []
    skipped = []
    total_bytes = 0
    for root_name in roots:
        root = ROOT / root_name
        if not root.is_dir() or root.is_symlink():
            continue
        for path in sorted(root.rglob("*")):
            if not path.is_file() or path.is_symlink():
                continue
            rel = path.relative_to(ROOT).as_posix()
            parts = {part.casefold() for part in Path(rel).parts}
            lower_name = path.name.casefold()
            if parts & denied_names or any(part.startswith(".") for part in Path(rel).parts):
                continue
            if any(fragment in lower_name for fragment in denied_fragments):
                continue
            if path.suffix.casefold() not in allowed_suffixes:
                continue
            try:
                size = path.stat().st_size
                if size > MAX_FILE_BYTES:
                    skipped.append(rel + " (over size limit)")
                    continue
                body = path.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                skipped.append(rel + " (not readable UTF-8)")
                continue
            if "\x00" in body or "-----BEGIN PRIVATE KEY-----" in body:
                skipped.append(rel + " (binary/private-key content)")
                continue
            if secret_assignment.search(body) or re.search(r"(?i)\bBearer\s+[A-Za-z0-9._-]{24,}", body):
                skipped.append(rel + " (possible embedded credential)")
                continue
            selected.append((rel, path))
            total_bytes += size
    if not selected:
        return "No safe local source files were found; nothing was staged or uploaded."
    if len(selected) > 100 or total_bytes > 5 * 1024 * 1024:
        raise AgentError(f"Safe source snapshot exceeds bounds: files={len(selected)}, bytes={total_bytes}.")
    paths = sorted(rel for rel, _ in selected)
    run_git("add", "-f", "--", *paths)
    staged = run_git("diff", "--cached", "--name-only").splitlines()
    if staged != paths:
        raise AgentError("Refusing source snapshot: staged paths differ from the audited file list.")
    if subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=ROOT).returncode == 0:
        return f"All {len(paths)} audited local source/document files already match GitHub; {len(skipped)} files were safely excluded."
    run_git("commit", "-m", "Mythveil: sync audited local source and project manuals")
    sync_branch()
    shown = ", ".join(paths[:18]) + (f", ... and {len(paths)-18} more" if len(paths)>18 else "")
    omitted = ", ".join(skipped[:10]) or "none"
    if len(skipped)>10: omitted += f", ... and {len(skipped)-10} more"
    return f"Uploaded {len(paths)} audited UTF-8 source/document files ({total_bytes} bytes) from admin/, creator/, tests/, manuals/. Files: {shown}. Excluded {len(skipped)} files after safety screening: {omitted}. No databases, credentials, media, models, runtime state, or backups were staged."
def inspect_android_candidates() -> str:
    base = (Path.home() / "tmp_ai_ani_inspect").resolve()
    roots = (base / "AI-Ani-Studio-Android-v0.2", base / "app")
    allowed = {".kt", ".java", ".py", ".xml", ".kts", ".gradle", ".md"}
    denied = {".git", ".gradle", "build", "__pycache__", "assets", "models", "secrets", "credentials"}
    found = []
    excerpts = []
    for root in roots:
        if not root.is_dir() or root.is_symlink():
            continue
        for path in sorted(root.rglob("*")):
            if not path.is_file() or path.is_symlink() or path.suffix.casefold() not in allowed:
                continue
            try:
                rel_parts = path.relative_to(root).parts
                if any(part.casefold() in denied or part.startswith(".") for part in rel_parts):
                    continue
                size = path.stat().st_size
                if size > 96 * 1024:
                    continue
                body = path.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                continue
            if "\\x00" in body or "-----BEGIN PRIVATE KEY-----" in body:
                continue
            label = str(path.relative_to(base))
            found.append(label)
            if path.name in {"settings.gradle.kts", "build.gradle.kts", "build.gradle", "AndroidManifest.xml"}:
                excerpts.append("\\n--- " + label + " ---\\n" + body[:1200])
            elif path.suffix.casefold() in {".kt", ".java", ".py"}:
                excerpts.append("\\n--- " + label + " ---\\n" + body[:4200])
            if len(found) >= 160 or sum(len(x) for x in excerpts) > 22000:
                break
        if len(found) >= 160 or sum(len(x) for x in excerpts) > 22000:
            break
    listing = "\n".join(found[:160]) or "No candidate source files found."
    detail = "".join(excerpts)[:22500]
    return "CANDIDATE FILES (" + str(len(found)) + "):\\n" + listing + "\\nSOURCE EXCERPTS:" + (detail or "No matching source excerpts.")
def phonon_cpu_probe() -> tuple[int, str]:
    if sys.platform != "android" or not shutil.which("cargo") or not shutil.which("rustc"):
        return 2, "PHONON HELD: Termux Android and Rust/Cargo are required."
    state = STATE_DIR / "phonon-cpu-probe"
    source = state / "xn-ptts"
    install = state / "install"
    cache = state / "hf-cache"
    state.mkdir(parents=True, exist_ok=True)
    def available_kb() -> int:
        for module_name in ("playwright", "PIL", "numpy", "cv2"):
            try:
                module = __import__(module_name)
                version = getattr(module, "__version__", "installed")
                output.append("PY_" + module_name.upper() + "=" + str(version)[:100])
            except Exception as exc:
                output.append("PY_" + module_name.upper() + "=NOT_AVAILABLE (" + type(exc).__name__ + ")")
        try:
            ff = shutil.which("ffmpeg")
            if ff:
                result = run_bounded([ff, "-hide_banner", "-encoders"], cwd=ROOT, timeout=20)
                output.append("FFMPEG_ENCODER_PROBE exit=" + str(result.returncode)
                              + " has_libx264=" + str("libx264" in (result.stdout or ""))
                              + " has_mediacodec=" + str("mediacodec" in (result.stdout or "").casefold()))
        except Exception as exc:
            output.append("FFMPEG_ENCODER_PROBE=ERROR " + type(exc).__name__ + ": " + str(exc)[:160])
        try:
            for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1])
        except (OSError, ValueError, IndexError):
            pass
        return 0
    def busy_runtime(ignore_process_group: int | None = None, ignore_build_root: Path | None = None) -> list[str]:
        found = []
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                pid = int(entry.name)
                if pid == os.getpid():
                    continue
                raw = (entry / "cmdline").read_bytes()[:4096]
                cmd = raw.replace(bytes([0]), b" ").decode("utf-8", "replace").casefold()
                if ignore_process_group is not None:
                    try:
                        if os.getpgid(pid) == ignore_process_group:
                            continue
                    except OSError:
                        pass
                if ignore_build_root is not None:
                    try:
                        argv0 = cmd.split(maxsplit=1)[0].strip()
                        executable = Path(argv0).name
                        build_root = str(ignore_build_root.resolve()).casefold()
                        is_compiler = executable in {"cargo", "rustc", "build-script"}
                        if is_compiler and build_root in cmd:
                            continue
                    except (OSError, ValueError, IndexError):
                        pass
                if any(token in cmd for token in ("osatura", "ffmpeg", "ptts")):
                    found.append("pid=" + str(pid) + " " + cmd[:180])
            except (OSError, PermissionError):
                continue
        return found[:8]
    def monitored(args: list[str], cwd: Path, env: dict, timeout: int, label: str):
        with tempfile.TemporaryFile() as log:
            proc = subprocess.Popen(
                args, cwd=str(cwd), env=env, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True
            )
            started = time.monotonic()
            reason = ""
            while proc.poll() is None:
                if available_kb() < 350 * 1024:
                    reason = "stopped: MemAvailable fell below 350 MiB"
                elif busy_runtime(ignore_process_group=proc.pid, ignore_build_root=state):
                    reason = "stopped: a production/model/render process appeared"
                elif time.monotonic() - started > timeout:
                    reason = "stopped: " + label + " exceeded " + str(timeout) + " seconds"
                if reason:
                    try:
                        os.killpg(proc.pid, signal.SIGTERM)
                    except OSError:
                        proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        try:
                            os.killpg(proc.pid, signal.SIGKILL)
                        except OSError:
                            proc.kill()
                        proc.wait(timeout=5)
                    break
                time.sleep(1)
            log.flush()
            size = log.tell()
            log.seek(max(0, size - 7000))
            tail = log.read().decode("utf-8", "replace")
            elapsed = round(time.monotonic() - started, 2)
            if reason:
                raise RuntimeError(label + " " + reason + ". Log tail: " + tail[-5000:])
            return proc.returncode, tail, elapsed
    mem = available_kb()
    free = shutil.disk_usage(Path.home()).free
    if mem < 800 * 1024:
        return 2, "PHONON HELD: only " + str(mem) + " KiB RAM available; need at least 800 MiB."
    if free < 3 * 1024 * 1024 * 1024:
        return 2, "PHONON HELD: less than 3 GiB free storage."
    active = busy_runtime()
    if active:
        return 2, "PHONON HELD: active render/model process detected: " + repr(active)
    if shutil.which("git") is None:
        return 2, "PHONON HELD: git is not installed."
    output = [
        "ISOLATED PHONON 31M CPU PROBE",
        "No Mythveil source/config, Creator jobs, Telegram, or YouTube are changed.",
        "Initial MemAvailable_KiB=" + str(mem),
        "Initial free_disk_bytes=" + str(free),
        "Model: gradium/phonon-31m-en (English, Apache-2.0).",
    ]
    if not (source / ".git").is_dir():
        if source.exists():
            raise RuntimeError("Phonon source cache exists but is not a Git checkout; preserving it.")
        state.mkdir(parents=True, exist_ok=True)
        clone_code, clone_log, clone_time = monitored(
            ["git", "clone", "--depth", "1", "--branch", "v0.7.0",
             "https://github.com/gradium-ai/xn-ptts.git", str(source)],
            state, os.environ.copy(), 240, "Phonon source download"
        )
        output.append("SOURCE_CLONE exit=" + str(clone_code) + " seconds=" + str(clone_time))
        if clone_code != 0:
            return 1, "\n".join(output + [clone_log[-5000:]])
    else:
        head = subprocess.run(
            ["git", "describe", "--tags", "--exact-match"], cwd=str(source),
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15, check=False
        )
        if head.returncode != 0 or head.stdout.strip() != "v0.7.0":
            return 2, "\n".join(output + ["Existing Phonon source cache is not the pinned v0.7.0 tag; preserved."])
    binary = install / "bin" / "ptts"
    env = os.environ.copy()
    env["CARGO_HOME"] = str(state / "cargo-home")
    env["CARGO_BUILD_JOBS"] = "1"
    env["CARGO_INCREMENTAL"] = "0"
    env["CARGO_PROFILE_RELEASE_DEBUG"] = "0"
    env["CARGO_PROFILE_RELEASE_CODEGEN_UNITS"] = "16"
    env["RUSTFLAGS"] = "-C debuginfo=0"
    env["HF_HOME"] = str(cache)
    env["XDG_CACHE_HOME"] = str(state / "xdg-cache")
    if not binary.is_file():
        code, log, elapsed = monitored(
            ["cargo", "install", "--path", str(source / "ptts"), "--locked",
             "--features", "cli", "--root", str(install)],
            source, env, 1800, "Phonon Rust build"
        )
        output.append("CARGO_BUILD exit=" + str(code) + " seconds=" + str(elapsed))
        if code != 0:
            return 1, "\n".join(output + [log[-6000:]])
    if not binary.is_file():
        return 1, "\n".join(output + ["Build returned without the ptts executable."])
    help_code, help_text, _ = monitored([str(binary), "--help"], source, env, 25, "Phonon CLI help")
    if help_code != 0 or "--lang" not in help_text or "--quant" not in help_text:
        return 1, "\n".join(output + ["Phonon CLI help validation failed.", help_text[-3000:]])
    shared = Path.home() / "storage" / "shared" / "Music"
    try:
        if (Path.home() / "storage" / "shared").is_dir():
            shared.mkdir(parents=True, exist_ok=True)
            target_dir = shared
        else:
            target_dir = state
    except OSError:
        target_dir = state
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    wav = target_dir / ("Mythveil-Phonon-Test-" + stamp + ".wav")
    if wav.exists() or wav.is_symlink():
        return 2, "\n".join(output + ["Refusing to overwrite existing sample: " + str(wav)])
    sample = (
        "Imagine a forest just after a night of heavy rain. "
        "A single drop falls from a leaf. Beneath the soil, tiny roots carry water through the darkness. "
        "What happens next is almost invisible, yet it can transform an entire ecosystem."
    )
    model_dir = state / "checkpoint-92741c5b"
    model_dir.mkdir(parents=True, exist_ok=True)
    revision = "92741c5b07d085ff840e26fea8ce43110b87852f"
    model_files = {
        "config.json": None,
        "tokenizer.json": None,
        "default-voice.safetensors": None,
        "model.q8.gguf": "a7d9aad2cd6dc66473f24a08bc6d2939030ef4d751ef82349361fbef3272dbae",
    }
    for filename, expected_hash in model_files.items():
        destination = model_dir / filename
        if destination.is_file() and destination.stat().st_size > 1024:
            if expected_hash and shutil.which("sha256sum"):
                check = subprocess.run(["sha256sum", str(destination)], text=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       timeout=15, check=False)
                if check.returncode == 0 and check.stdout.split()[0] == expected_hash:
                    continue
            elif not expected_hash:
                continue
        url = ("https://huggingface.co/gradium/phonon-31m-en/resolve/"
               + revision + "/" + filename)
        download_code, download_log, download_time = monitored(
            ["curl", "--fail", "--location", "--retry", "2", "--connect-timeout", "20",
             "--max-time", "240", "--output", str(destination), url],
            state, env, 260, "Phonon checkpoint download " + filename
        )
        output.append("MODEL_FILE " + filename + " exit=" + str(download_code)
                      + " seconds=" + str(download_time))
        if download_code != 0 or not destination.is_file() or destination.stat().st_size < 1024:
            return 1, "\n".join(output + ["Checkpoint download failed: " + filename,
                                             download_log[-2500:]])
        if expected_hash:
            if not shutil.which("sha256sum"):
                return 2, "\n".join(output + ["sha256sum unavailable; refusing unverified model weights."])
            check = subprocess.run(["sha256sum", str(destination)], text=True,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   timeout=15, check=False)
            if check.returncode != 0 or check.stdout.split()[0] != expected_hash:
                return 1, "\n".join(output + ["Model weight SHA-256 mismatch: " + filename])
    env["HF_HUB_OFFLINE"] = "1"
    command = [str(binary), "--model", str(model_dir), "--lang", "en",
               "--quant", "q8", "--threads", "2",
               "--condition", "duration_delta=0.2", sample, "-o", str(wav)]
    code, log, elapsed = monitored(command, source, env, 240, "Phonon synthesis")
    output.append("SYNTHESIS exit=" + str(code) + " seconds=" + str(elapsed))
    if code != 0 or not wav.is_file() or wav.stat().st_size < 4096:
        return 1, "\n".join(output + ["Phonon did not produce a valid WAV.", log[-5000:]])
    ffprobe = shutil.which("ffprobe")
    probe_text = "ffprobe unavailable"
    if ffprobe:
        probe = subprocess.run(
            [ffprobe, "-v", "error", "-show_entries",
             "format=duration,size:stream=codec_name,sample_rate,channels",
             "-of", "default=noprint_wrappers=1", str(wav)],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            timeout=20, check=False
        )
        probe_text = probe.stdout.strip()[:1200]
        if probe.returncode != 0:
            return 1, "\n".join(output + ["ffprobe validation failed: " + probe_text])
    output.extend([
        "RESULT=PASS",
        "SAMPLE_PATH=" + str(wav),
        "SAMPLE_BYTES=" + str(wav.stat().st_size),
        "AUDIO_PROBE=" + probe_text,
        "FINAL_MemAvailable_KiB=" + str(available_kb()),
        "FINAL_free_disk_bytes=" + str(shutil.disk_usage(Path.home()).free),
        "SAMPLE_TEXT=" + sample,
        "Listen to the generated WAV to evaluate Phonon speech quality.",
    ])
    return 0, "\n".join(output)
def audio_diagnostic(req: dict) -> tuple[int, str]:
    job_id = req["job_id"]
    if not re.fullmatch(r"mv_\d{8}_\d{6}_\d{6}", job_id):
        raise AgentError("Invalid audio diagnostic job ID.")
    engine_root = str(ROOT / "engine")
    if engine_root not in sys.path:
        sys.path.insert(0, engine_root)
    from pipeline.state import load_job, job_dir
    from pipeline.production import make_audio
    job = load_job(job_id)
    if job.get("test_job") is not True or job.get("topic_source") != "owner_authorized_end_to_end_test":
        raise AgentError("Audio diagnostic is restricted to owner-authorized E2E test jobs.")
    audio_path = job_dir(job_id) / "audio" / "narration.wav"
    if audio_path.exists() or audio_path.is_symlink():
        raise AgentError("Existing narration output found; refusing to overwrite it.")
    result = make_audio(job_id)
    if not result.is_file() or result.stat().st_size < 4096:
        raise AgentError("Audio diagnostic returned without a valid WAV.")
    updated = load_job(job_id)
    return 0, json.dumps({
        "job_id": job_id,
        "status": updated.get("stages", {}).get("audio_captions", {}).get("status"),
        "audio_bytes": result.stat().st_size,
        "audio_duration_seconds": updated.get("outputs", {}).get("audio_duration_seconds"),
        "voice_id": updated.get("outputs", {}).get("voice_id"),
        "dialogue_voice_ids": updated.get("outputs", {}).get("dialogue_voice_ids"),
    }, ensure_ascii=False, indent=2)
def inspect_e2e_report(req: dict) -> tuple[int, str]:
    job_id = req["job_id"]
    jobs_root = (ROOT / "engine" / "jobs").resolve()
    job_folder = jobs_root / job_id
    if jobs_root.is_symlink() or job_folder.is_symlink() or not job_folder.is_dir():
        raise AgentError("E2E job folder is missing or unsafe.")
    if job_folder.resolve().parent != jobs_root:
        raise AgentError("E2E job folder escaped the jobs root.")
    report_path = job_folder / "reports" / "end_to_end_test_report.json"
    if not report_path.is_file():
        report_path = job_folder / "reports" / "pipeline_test_report.json"
    job_path = job_folder / "job.json"
    if (report_path.is_symlink() or not report_path.is_file()
            or job_path.is_symlink() or not job_path.is_file()):
        raise AgentError("E2E report or job manifest is missing or unsafe.")
    report = json.loads(report_path.read_text(encoding="utf-8"))
    job = json.loads(job_path.read_text(encoding="utf-8"))
    outputs = job.get("outputs", {}) if isinstance(job, dict) else {}
    def probe_video(raw_path):
        if not isinstance(raw_path, str) or not raw_path.strip():
            return {"error": "video path missing"}
        candidate = Path(raw_path)
        if not candidate.is_absolute():
            candidate = ROOT / candidate
        if candidate.is_symlink() or not candidate.is_file():
            return {"path": str(candidate), "exists": False}
        resolved = candidate.resolve()
        if job_folder.resolve() not in resolved.parents:
            return {"path": str(resolved), "error": "video path is outside this job folder"}
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            return {"path": str(resolved), "error": "ffprobe unavailable"}
        result = subprocess.run(
            [ffprobe, "-v", "error", "-show_streams", "-show_format", "-of", "json", str(resolved)],
            cwd=job_folder, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=90, check=False
        )
        if result.returncode != 0:
            return {"path": str(resolved), "ffprobe_exit": result.returncode,
                    "ffprobe_output": result.stdout[-1000:]}
        data = json.loads(result.stdout)
        streams = data.get("streams", [])
        video = next((item for item in streams if item.get("codec_type") == "video"), None)
        audio = next((item for item in streams if item.get("codec_type") == "audio"), None)
        fmt = data.get("format", {})
        return {
            "path": str(resolved),
            "bytes": resolved.stat().st_size,
            "duration_seconds": fmt.get("duration"),
            "format_name": fmt.get("format_name"),
            "video": ({
                "codec": video.get("codec_name"),
                "width": video.get("width"),
                "height": video.get("height"),
                "r_frame_rate": video.get("r_frame_rate"),
                "avg_frame_rate": video.get("avg_frame_rate"),
                "pix_fmt": video.get("pix_fmt"),
                "duration": video.get("duration"),
            } if video else None),
            "audio": ({
                "codec": audio.get("codec_name"),
                "sample_rate": audio.get("sample_rate"),
                "channels": audio.get("channels"),
                "duration": audio.get("duration"),
            } if audio else None),
        }
    script_details = {}
    raw_script_path = outputs.get("script")
    if isinstance(raw_script_path, str) and raw_script_path.strip():
        script_candidate = Path(raw_script_path)
        if not script_candidate.is_absolute():
            script_candidate = ROOT / script_candidate
        if not script_candidate.is_symlink() and script_candidate.is_file():
            script_resolved = script_candidate.resolve()
            if job_folder.resolve() in script_resolved.parents:
                script_data = json.loads(script_resolved.read_text(encoding="utf-8"))
                narration = script_data.get("narration", "")
                scenes = script_data.get("scenes", [])
                script_details = {
                    "title": script_data.get("title"),
                    "word_count": len(narration.split()) if isinstance(narration, str) else 0,
                    "narration": narration[:4200] if isinstance(narration, str) else "",
                    "scene_count": len(scenes) if isinstance(scenes, list) else 0,
                }
    master_path = outputs.get("video") or report.get("master_video")
    telegram_path = outputs.get("telegram_video") or report.get("telegram_video")
    summary = {
        "job_id": job_id,
        "script": script_details,
        "report_status": report.get("status"),
        "report_error": report.get("error"),
        "audio_duration_seconds": outputs.get("audio_duration_seconds", report.get("audio_duration_seconds")),
        "render_stage": job.get("stages", {}).get("render", {}),
        "renderer": outputs.get("renderer"),
        "animation_style": outputs.get("animation_style"),
        "image_count": len(outputs.get("images", [])),
        "master_validation": report.get("master_validation"),
        "telegram_validation": report.get("telegram_validation"),
        "master_probe": probe_video(master_path),
        "telegram_probe": probe_video(telegram_path),
    }
    return 0, json.dumps(summary, ensure_ascii=False, indent=2)[:6500]
def inspect_creator_replacement_jobs() -> str:
    jobs_root = (ROOT / "engine" / "jobs").resolve()
    if jobs_root.is_symlink() or not jobs_root.is_dir():
        raise AgentError("Engine jobs directory is missing or unsafe.")
    targets = {
        "INC-20261118-797AC55A": "creator_2",
        "INC-20261118-31681DAA": "mythveil_creator",
    }
    found = []
    for folder in sorted(jobs_root.iterdir(), key=lambda p: p.name):
        if folder.is_symlink() or not folder.is_dir():
            continue
        manifest_path = folder / "job.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            continue
        try:
            job = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        incident = job.get("replacement_for_incident_id")
        if incident not in targets or job.get("creator_id") != targets[incident]:
            continue
        lines = [
            "JOB " + folder.name + " creator=" + str(job.get("creator_id")),
            "incident=" + str(incident),
            "failure=" + json.dumps(job.get("failure"), ensure_ascii=False)[:700],
            "stages=" + json.dumps(job.get("stages"), ensure_ascii=False)[:900],
        ]
        script_path = folder / "script" / "script.json"
        if script_path.is_symlink() or not script_path.is_file():
            lines.append("script=missing")
        else:
            try:
                data = json.loads(script_path.read_text(encoding="utf-8"))
                lines.append("title=" + str(data.get("title", ""))[:160])
                lines.append("narration=" + str(data.get("narration", ""))[:2400])
                for index, scene in enumerate(data.get("scenes", []), 1):
                    if not isinstance(scene, dict):
                        continue
                    visual = scene.get("visual") if isinstance(scene.get("visual"), dict) else {}
                    chars = visual.get("characters", []) if isinstance(visual, dict) else []
                    char_ids = [
                        str(item.get("character_id", "")) + ":" + str(item.get("name", ""))
                        for item in chars if isinstance(item, dict)
                    ]
                    dialogue = scene.get("dialogue", [])
                    dialogue_rows = [
                        str(item.get("speaker_id", "")) + "=>" + str(item.get("text", ""))[:180]
                        for item in dialogue if isinstance(item, dict)
                    ] if isinstance(dialogue, list) else ["INVALID_DIALOGUE"]
                    lines.append(
                        "SCENE " + str(index) + " chars=" + json.dumps(char_ids, ensure_ascii=False)
                        + " dialogue=" + json.dumps(dialogue_rows, ensure_ascii=False)
                        + " segment=" + str(scene.get("narration_segment", ""))[:220]
                    )
            except (OSError, json.JSONDecodeError) as exc:
                lines.append("script_read_error=" + type(exc).__name__ + ": " + str(exc)[:180])
        found.append("\n".join(lines))
    database = ROOT / "multibot" / "control.db"
    state_lines = ["EXACT JARVIS AND SUPPORT RECORDS"]
    if database.is_symlink() or not database.is_file():
        state_lines.append("control database missing or unsafe")
    else:
        with sqlite3.connect("file:" + str(database) + "?mode=ro", uri=True) as db:
            db.row_factory = sqlite3.Row
            for table, key, ids in (
                ("jarvis_events", "event_id", (
                    "GDN-20261118-407C9EEA38", "GDN-20261118-24F65AF62A"
                )),
                ("support_incidents", "incident_id", (
                    "INC-20261118-797AC55A", "INC-20261118-31681DAA"
                )),
            ):
                exists = db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                    (table,),
                ).fetchone()
                if not exists:
                    state_lines.append(table + ": table missing")
                    continue
                placeholders = ",".join("?" for _ in ids)
                rows = db.execute(
                    "SELECT * FROM " + table + " WHERE " + key
                    + " IN (" + placeholders + ")", ids
                ).fetchall()
                state_lines.append(table + "_rows=" + str(len(rows)))
                for row in rows:
                    data = dict(row)
                    allowed = (
                        "event_id", "incident_id", "creator_id", "status", "phase",
                        "source_incident_id", "job_id", "resolved_by", "resolution"
                    )
                    state_lines.append(json.dumps(
                        {name: data.get(name) for name in allowed if name in data},
                        ensure_ascii=False, sort_keys=True
                    )[:1200])
    body = "\n\n".join(found) if found else "No replacement jobs found for the two exact incidents."
    return body + "\n\n" + "\n".join(state_lines)
def locate_job_artifact(job_id: str, engine_root=None) -> tuple[str, str | None]:
    if not re.fullmatch(r"mv_[A-Za-z0-9_-]{8,64}", str(job_id or "")):
        return "missing", None
    engine_root = Path(engine_root or (ROOT / "engine")).resolve()
    matches = []
    unsafe = []
    for label in ("jobs", "how_jobs", "whatif_jobs", "why_jobs", "trash"):
        root = engine_root / label
        candidate = root / str(job_id)
        try:
            if root.is_symlink() or candidate.is_symlink():
                unsafe.append(label)
                continue
            if not candidate.exists():
                continue
            if not candidate.is_dir() or not candidate.resolve().is_relative_to(root.resolve()):
                unsafe.append(label)
                continue
            manifest = candidate / "job.json"
            if manifest.is_symlink():
                unsafe.append(label)
            elif manifest.is_file():
                matches.append(label)
            else:
                matches.append(label + ":folder_without_manifest")
        except OSError:
            unsafe.append(label)
    if unsafe:
        return "unsafe", ",".join(unsafe)
    if len(matches) > 1:
        return "duplicate", ",".join(matches)
    if not matches:
        return "missing", None
    label = matches[0]
    if label == "trash":
        return "archived", label
    if label.endswith(":folder_without_manifest"):
        return "folder_without_manifest", label.split(":", 1)[0]
    return "present", label
def admin_post_restart_audit():
    """Verify the current supervised Admin and isolate errors after its latest start."""
    prefix = Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr"))
    service = "mythveil-admin"
    service_dir = prefix / "var" / "service" / service
    sv = shutil.which("sv")
    if not sv:
        raise AgentError("runit sv is unavailable.")
    sys.path.insert(0, str(ROOT / "tools"))
    import runit_adopt
    admin_pids = runit_adopt.find_role_pids("admin", ROOT)
    def parent_pid(pid):
        try:
            status_text = (Path("/proc") / str(pid) / "status").read_text(encoding="utf-8")
            match = re.search(r"(?m)^PPid:\s*(\d+)$", status_text)
            return int(match.group(1)) if match else None
        except (OSError, ValueError):
            return None

    def process_cmdline(pid):
        try:
            return (Path("/proc") / str(pid) / "cmdline").read_bytes().replace(
                bytes([0]), b" "
            ).decode("utf-8", "replace").strip()
        except OSError:
            return ""

    runsv_pids = []
    for admin_pid in admin_pids:
        adopter_pid = parent_pid(admin_pid)
        if adopter_pid is None or "runit_adopt.py admin" not in process_cmdline(adopter_pid):
            continue
        supervisor_pid = parent_pid(adopter_pid)
        if supervisor_pid is None:
            continue
        supervisor_cmd = process_cmdline(supervisor_pid)
        try:
            supervisor_cwd = os.readlink(Path("/proc") / str(supervisor_pid) / "cwd")
        except OSError:
            supervisor_cwd = ""
        executable = Path(supervisor_cmd.split(" ", 1)[0]).name if supervisor_cmd else ""
        if (executable == "runsv"
                and (service in supervisor_cmd or supervisor_cwd == str(service_dir))):
            runsv_pids.append(supervisor_pid)
    status = subprocess.run([sv, "status", service], text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            timeout=8, check=False).stdout.strip()
    log_path = ROOT / "logs" / "admin-service.log"
    if not log_path.is_file() or log_path.is_symlink():
        raise AgentError("Admin service log is missing or unsafe.")
    log_text = log_path.read_text(encoding="utf-8", errors="replace")[-2_000_000:]
    marker = "Admin Bot supervised entry:"
    if marker not in log_text:
        raise AgentError("No Admin supervised-start marker found in service log.")
    after_start = log_text.rsplit(marker, 1)[1]
    loop_errors = after_start.count("Event loop is closed")
    network_warnings = after_start.count("ADMIN TELEGRAM NETWORK WARNING:")
    health_summary = "unavailable"
    control_db = ROOT / "multibot" / "control.db"
    try:
        with sqlite3.connect(
            "file:" + str(control_db) + "?mode=ro", uri=True, timeout=3
        ) as health_db:
            health_db.row_factory = sqlite3.Row
            health_row = health_db.execute(
                "SELECT event_loop_heartbeat_at,telegram_probe_at,"
                "telegram_probe_ok,telegram_probe_error,updater_running,"
                "last_update_at,last_update_type,updated_at "
                "FROM bot_health WHERE bot_key='admin'"
            ).fetchone()
        if health_row:
            health = dict(health_row)
            now = time.time()
            def age(value):
                return "never" if value is None else str(max(0, int(now - float(value)))) + "s"
            health_summary = (
                "updater_running=" + str(bool(health["updater_running"]))
                + "; event_loop_heartbeat_age=" + age(health["event_loop_heartbeat_at"])
                + "; telegram_probe_ok=" + str(health["telegram_probe_ok"])
                + "; telegram_probe_age=" + age(health["telegram_probe_at"])
                + "; last_update_age=" + age(health["last_update_at"])
                + "; last_update_type=" + str(health["last_update_type"] or "none")
                + "; health_updated_age=" + age(health["updated_at"])
            )
        else:
            health_summary = "Admin bot_health row not present"
    except Exception as exc:
        health_summary = "unavailable:" + type(exc).__name__
    if not status.startswith("run:") or len(admin_pids) != 1:
        raise AgentError("Admin supervision check failed: status=" + status
                         + "; admin_pids=" + repr(admin_pids)
                         + "; runsv_parent_pids=" + repr(sorted(set(runsv_pids))))
    startup_marker = "ADMIN CONTROL DATABASE INITIALIZATION FAILED"
    marker_index = log_text.rfind(startup_marker)
    if marker_index >= 0:
        diagnostic_lines = log_text[marker_index:].splitlines()[-35:]
    else:
        diagnostic_lines = [
            line for line in log_text.splitlines()[-160:]
            if any(term in line for term in (
                "ADMIN CONTROL INIT", "sqlite3.", "OperationalError",
                "IntegrityError", "DatabaseError", "PermissionError",
            ))
        ][-20:]
    diagnostic_text = "\\n".join(diagnostic_lines)
    diagnostic_text = re.sub(
        r"(?i)(token|api[_-]?key|secret|password)(\\s*[:=]\\s*)\\S+",
        r"\\1\\2[REDACTED]", diagnostic_text
    )[-9000:]
    # Repeated Admin restarts can be caused by the Agent's source-reload
    # controller. Include its bounded decision trail so a healthy post-start
    # snapshot cannot hide a restart loop.
    agent_log_path = STATE_DIR / "service.log"
    reload_lines = []
    try:
        agent_lines = agent_log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-5000:]
        markers = (
            "ADMIN SOURCE UPDATE DETECTED", "ADMIN SOURCE VALIDATED",
            "ADMIN RELOAD", "CREATOR SUPERVISOR RELOAD",
        )
        reload_lines = [line for line in agent_lines if any(marker in line for marker in markers)][-35:]
    except OSError as exc:
        reload_lines = ["Agent service log unavailable: " + type(exc).__name__]
    reload_text = "\\n".join(reload_lines)
    reload_text = re.sub(
        r"(?i)(token|api[_-]?key|secret|password)(\\s*[:=]\\s*)\\S+",
        r"\\1\\2[REDACTED]", reload_text
    )[-6500:]
    try:
        agent_state = load_state()
        current_fingerprint = admin_code_fingerprint()
        reload_state = (
            "fingerprint_matches=" + str(agent_state.get("admin_code_fingerprint") == current_fingerprint)
            + "; reload_pending=" + str(bool(agent_state.get("admin_reload_pending")))
            + "; last_verified_reload=" + repr(agent_state.get("admin_last_reload_at"))
        )
    except Exception as exc:
        reload_state = "unavailable:" + type(exc).__name__
    return (
        "ADMIN_POST_RESTART=PASS\\n"
        + "service_status=" + status + "\\n"
        + "admin_pids=" + repr(admin_pids) + "\\n"
        + "runsv_pids=" + repr(sorted(set(runsv_pids))) + "\\n"
        + "event_loop_closed_errors_after_latest_start=" + str(loop_errors) + "\\n"
        + "telegram_network_warnings_after_latest_start=" + str(network_warnings) + "\\n"
        + "historical_event_loop_errors_before_latest_start="
        + str(log_text.rsplit(marker, 1)[0].count("Event loop is closed"))
        + "\\nADMIN_TELEGRAM_RUNTIME_HEALTH=" + health_summary
        + "\\nADMIN_STARTUP_DIAGNOSTICS\\n"
        + (diagnostic_text or "No matching startup diagnostics in log tail.")
        + "\\nADMIN_AGENT_RELOAD_STATE=" + reload_state
        + "\\nADMIN_AGENT_RELOAD_EVENTS\\n"
        + (reload_text or "No Admin/Creator source reload events in Agent log tail.")
    )


def admin_telegram_health_check():
    """Read-only Telegram API identity and webhook check; never print the token."""
    import urllib.request

    token_path = Path.home() / "hiddenwhy-admin" / "secrets" / "admin_bot_token.txt"
    if not token_path.is_file():
        raise AgentError("Admin Telegram token file is missing.")
    token = token_path.read_text(encoding="utf-8").strip()
    if not token or ":" not in token:
        raise AgentError("Admin Telegram token is empty or malformed.")
    results = {}
    for method in ("getMe", "getWebhookInfo"):
        request = urllib.request.Request(
            "https://api.telegram.org/bot" + token + "/" + method,
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                payload = json.loads(response.read(256 * 1024).decode("utf-8"))
        except Exception as exc:
            raise AgentError("Telegram " + method + " check failed: "
                             + type(exc).__name__ + ": " + str(exc)[:180]) from None
        if not isinstance(payload, dict) or payload.get("ok") is not True:
            raise AgentError("Telegram " + method + " returned an unsuccessful API response.")
        results[method] = payload.get("result") or {}
    me = results["getMe"]
    webhook = results["getWebhookInfo"]
    return (
        "TELEGRAM_ADMIN_API=PASS\n"
        + "bot_id=" + str(me.get("id", "unknown")) + "\n"
        + "bot_username=@" + str(me.get("username", "unknown")) + "\n"
        + "webhook_configured=" + str(bool(webhook.get("url"))) + "\n"
        + "pending_updates=" + str(webhook.get("pending_update_count", "unknown"))
    )


def inspect_why_idea_failure() -> str:
    """Read-only, bounded diagnostics for failed Why idea discovery and durable sessions."""
    home = Path.home()
    root = home / "Mythveil"
    output = ["WHY IDEA DISCOVERY DIAGNOSTIC", "No process was stopped or started."]
    patterns = (
        "Why idea workflow failed", "Why idea history update failed",
        "Why idea discovery", "Why idea", "Gemini", "Groq",
        "cloud writers", "validation", "Traceback", "ERROR", "Error"
    )
    log_paths = [
        root / "logs" / "creators" / "mythveil_creator.log",
        root / "logs" / "creators" / "creator_2.log",
        root / "logs" / "creator-supervisor.log",
        home / ".cache" / "mythveil-agent" / "service.log",
    ]
    output.append("\\n[WHY-RELATED LOG EVENTS]")
    for path in log_paths:
        output.append("LOG " + str(path))
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()[-2500:]
            selected = [line for line in lines if any(p.casefold() in line.casefold() for p in patterns)][-35:]
            if not selected:
                output.append("No matching recent events.")
            for line in selected:
                line = re.sub(r"(?i)Bearer\\s+\\S+", "Bearer [REDACTED]", line)
                line = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\\s*[:=]\\s*)\\S+",
                              r"\\1\\2[REDACTED]", line)
                output.append(line[:650])
        except OSError as exc:
            output.append("Unavailable: " + type(exc).__name__)
    db_path = root / "creator" / "inbox" / "idea_sessions.sqlite3"
    output.append("\\n[IDEA SESSION DATABASE]")
    if db_path.is_file() and not db_path.is_symlink():
        try:
            db = sqlite3.connect("file:" + str(db_path) + "?mode=ro", uri=True, timeout=5)
            db.row_factory = sqlite3.Row
            rows = db.execute(
                "SELECT workflow,created_at,updated_at,ideas_json,states_json "
                "FROM idea_sessions ORDER BY created_at DESC LIMIT 20"
            ).fetchall()
            db.close()
            if not rows:
                output.append("No saved idea sessions exist.")
            for row in rows:
                try:
                    ideas = json.loads(row["ideas_json"])
                    states = json.loads(row["states_json"])
                    statuses = {}
                    for item in states if isinstance(states, list) else []:
                        status = str(item.get("status") or "pending") if isinstance(item, dict) else "pending"
                        statuses[status] = statuses.get(status, 0) + 1
                    output.append("SESSION workflow={workflow} created={created} updated={updated} ideas={count} states={states}".format(
                        workflow=row["workflow"], created=row["created_at"], updated=row["updated_at"],
                        count=len(ideas) if isinstance(ideas, list) else "invalid", states=statuses
                    ))
                except Exception as exc:
                    output.append("SESSION row decode failed: " + type(exc).__name__)
        except Exception as exc:
            output.append("Database read failed: " + type(exc).__name__ + ": " + str(exc)[:250])
    else:
        output.append("Idea session database does not exist.")
    return "\\n".join(output)[:14000]


def inspect_runtime() -> str:
    home = Path.home()
    jobs_root = home / "Mythveil" / "engine" / "jobs"
    prefix = Path(os.environ.get("PREFIX", str(home / "unknown-prefix")))
    service_root = prefix / "var" / "service"
    output = [
        "READ-ONLY RUNTIME INSPECTION",
        "MYTHVEIL_AGENT_BUILD " + AGENT_BUILD,
        "No process was stopped or started.",
    ]
    try:
        from importlib.metadata import version
        from telegram.ext import Application
        builder = Application.builder()
        names = (
            "connect_timeout", "read_timeout", "write_timeout", "pool_timeout",
            "get_updates_connect_timeout", "get_updates_read_timeout",
            "get_updates_write_timeout", "get_updates_pool_timeout",
        )
        supported = [name for name in names if callable(getattr(builder, name, None))]
        output.append(
            "TELEGRAM_CLIENT version=" + version("python-telegram-bot")
            + " timeout_builder_methods=" + ",".join(supported)
        )
    except Exception as exc:
        output.append("TELEGRAM_CLIENT diagnostic failed: " + type(exc).__name__ + ": " + str(exc)[:160])
    output.append("\\n[READ-ONLY TLS CONNECTIVITY]")
    for host in (
        "api.telegram.org",
        "generativelanguage.googleapis.com",
        "api.groq.com",
        "api.cloudflare.com",
    ):
        try:
            with socket.create_connection((host, 443), timeout=6) as raw_socket:
                context = ssl.create_default_context()
                with context.wrap_socket(raw_socket, server_hostname=host) as tls_socket:
                    output.append(host + ": PASS " + str(tls_socket.version()))
        except Exception as exc:
            output.append(
                host + ": FAIL " + type(exc).__name__ + ": " + str(exc)[:140]
            )
    for name in ("mythveil-agent", "mythveil-creator", "mythveil-admin", "mythveil-jarvis", "mythveil-agent-watchdog", "mythveil-gateway", "mythveil-headroom", "mythveil-omniroute"):
        run_file = service_root / name / "run"
        output.append("\n[SERVICE " + name + "]")
        if run_file.is_symlink():
            output.append("run: symlink -> " + os.readlink(run_file))
        elif run_file.is_file():
            try:
                launcher = run_file.read_text(encoding="utf-8")
                markers = [
                    marker for marker in (
                        "MYTHVEIL_JARVIS_RECOVERY_BOOTSTRAP_V1",
                        "mythveil-jarvis", "mythveil-agent", "mythveil-creator",
                        "mythveil-admin", "guardian", "supervisor",
                    ) if marker.casefold() in launcher.casefold()
                ]
                encoded = launcher.encode("utf-8")
                output.append("run: present bytes=" + str(len(encoded))
                              + " sha256=" + hashlib.sha256(encoded).hexdigest()
                              + " markers=" + repr(markers))
                output.append("run header: " + repr(launcher.splitlines()[:3]))
            except OSError as exc:
                output.append("run: unreadable (" + type(exc).__name__ + ")")
        else:
            output.append("run: missing")
        try:
            status = subprocess.run(
                ["sv", "status", name], text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=5, check=False
            )
            output.append("status: " + (status.stdout or "").strip()[:500])
        except (OSError, subprocess.TimeoutExpired) as exc:
            output.append("status: unavailable (" + type(exc).__name__ + ")")
    output.append("\\n[LEGACY PROVIDER RETIREMENT — READ ONLY]")
    try:
        from multibot.jarvis_legacy_services import inspect_legacy_gateway_state
        for item in inspect_legacy_gateway_state():
            output.append("PROVIDER_RETIREMENT " + json.dumps(item, sort_keys=True))
    except Exception as exc:
        output.append("PROVIDER_RETIREMENT unverified (" + type(exc).__name__ + ")")
    output.append("[RETIRED PROVIDER SOURCE PATHS — READ ONLY]")
    retired_provider_sources = (
        "tools/headroom_adapter_tests.py",
        "tools/headroom_runtime_check.py",
        "tools/headroom_service_install.py",
        "tools/omniroute_integration_tests.py",
        "tools/omniroute_provider_transfer.py",
    )
    try:
        local_head = run_git("rev-parse", "HEAD")
        for relative in retired_provider_sources:
            target = ROOT / relative
            if target.is_symlink():
                state = "symlink_preserved"
            elif not target.exists():
                state = "absent"
            elif not target.is_file():
                state = "non_regular_preserved"
            else:
                original = run_bounded(
                    ["git", "show", local_head + ":" + relative],
                    cwd=ROOT, timeout=15, text=False
                )
                if (original.returncode == 0
                        and isinstance(original.stdout, bytes)
                        and target.read_bytes() == original.stdout):
                    state = "unchanged_local_file_pending_safe_retirement"
                else:
                    state = "locally_modified_or_unverifiable_preserved"
            output.append("RETIRED_SOURCE " + relative + " state=" + state)
    except Exception as exc:
        output.append("RETIRED_SOURCE inventory unverified (" + type(exc).__name__ + ")")
    mem_values = {}
    try:
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition(":")
            if key in {"MemTotal", "MemAvailable", "SwapTotal", "SwapFree"}:
                fields = value.strip().split()
                if fields:
                    mem_values[key] = int(fields[0])
    except (OSError, ValueError):
        pass
    output.append("DEVICE_MEMORY_KB " + " ".join(
        key + "=" + str(value) for key, value in sorted(mem_values.items())
    ))
    proc_root = Path("/proc")
    records = {}
    parents = set()
    matching = set()
    for entry in sorted(proc_root.iterdir(), key=lambda p: p.name):
        if not entry.name.isdigit():
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
            args = [x.decode("utf-8", "replace") for x in raw.split(b"\0") if x]
            if not args:
                continue
            joined = " ".join(args)
            kind = None
            for marker, label in (
                ("/Mythveil/tools/mythveil_agent.py", "agent"),
                ("/Mythveil/multibot/jarvis_service.py", "jarvis"),
                ("/Mythveil/multibot/supervisor.py", "creator-supervisor"),
                ("/Mythveil/creator/bot.py", "creator-child"),
                ("/Mythveil/admin/legacy_admin/admin_bot.py", "admin"),
                ("/hiddenwhy-admin/", "legacy-admin-candidate"),
            ):
                if marker in joined:
                    kind = label
                    break
            try:
                cwd_value = str((entry / "cwd").resolve())
            except OSError:
                cwd_value = "unavailable"
            command_names = {Path(arg).name for arg in args}
            if kind is None and "admin_bot.py" in command_names and (
                cwd_value == str(home / "Mythveil" / "admin" / "legacy_admin")
            ):
                kind = "admin"
            if kind is None and cwd_value == str(home / "hiddenwhy-admin") and (
                "bot.py" in command_names or "admin_bot.py" in command_names
            ):
                kind = "legacy-admin-candidate"
            status_text = (entry / "status").read_text(encoding="utf-8", errors="replace")
            ppid_match = re.search(r"(?m)^PPid:\s*(\d+)", status_text)
            ppid = int(ppid_match.group(1)) if ppid_match else 0
            if kind:
                matching.add(int(entry.name))
                if ppid:
                    parents.add(ppid)
            env_creator = ""
            try:
                for item in (entry / "environ").read_bytes().split(b"\0"):
                    if item.startswith(b"MYTHVEIL_CREATOR_ID="):
                        env_creator = item.split(b"=", 1)[1].decode("utf-8", "replace")[:64]
                        break
            except OSError:
                pass
            rss_kb = vmsize_kb = 0
            try:
                for status_line in (entry / "status").read_text(encoding="utf-8", errors="replace").splitlines():
                    if status_line.startswith("VmRSS:"):
                        rss_kb = int(status_line.split()[1])
                    elif status_line.startswith("VmSize:"):
                        vmsize_kb = int(status_line.split()[1])
            except (OSError, ValueError, IndexError):
                pass
            records[int(entry.name)] = {
                "pid": int(entry.name), "ppid": ppid,
                "kind": kind or "other", "creator_id": env_creator or "not-set",
                "cwd": cwd_value[:220],
                "comm": (entry / "comm").read_text(encoding="utf-8", errors="replace").strip()[:100],
                "cmd": joined[:360], "rss_kb": rss_kb, "vmsize_kb": vmsize_kb,
            }
        except (OSError, PermissionError):
            continue
    related = set(matching) | parents
    for pid, item in records.items():
        if item["ppid"] in parents:
            related.add(pid)
    output.append("\n[MYTHVEIL PROCESSES AND DIRECT ANCESTRY]")
    if not related:
        output.append("No matching Mythveil Python processes found.")
    for pid in sorted(related):
        item = records.get(pid)
        if not item:
            output.append("PID " + str(pid) + " (not readable or exited)")
            continue
        output.append(
            "PID {pid} PPID {ppid} role={kind} creator_id={creator_id} rss_kb={rss_kb} vmsize_kb={vmsize_kb} cwd={cwd} comm={comm} cmd={cmd}".format(**item)
        )
    output.append("\n[TOP PROCESSES BY RESIDENT RAM]")
    for item in sorted(records.values(), key=lambda value: value["rss_kb"], reverse=True)[:15]:
        if item["rss_kb"]:
            output.append("PID {pid} rss_kb={rss_kb} role={kind} comm={comm} cmd={cmd}".format(**item))
    output.append("\n[CREATOR REGISTRY AND TOKEN PATHS — NO TOKEN CONTENT]")
    try:
        import sqlite3
        db_path = home / "Mythveil" / "multibot" / "control.db"
        with sqlite3.connect(str(db_path)) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("""
                SELECT c.creator_id,c.display_name,c.enabled,c.access_policy,c.production_authorized,
                       c.bot_token_file,c.niche,c.quota_limit,c.quota_reset_at,
                       c.production_mode,COALESCE(b.enabled,1) AS runtime_enabled
                FROM creators c LEFT JOIN bot_runtime b
                  ON b.bot_key='creator:' || c.creator_id
                ORDER BY c.creator_id
            """).fetchall()
            for row in rows:
                token = Path(row["bot_token_file"] or "").expanduser()
                if token and not token.is_absolute():
                    token = home / "Mythveil" / token
                output.append(
                    "creator={creator_id} display_name={display_name} enabled={enabled} runtime_enabled={runtime_enabled} policy={access_policy} authorized={production_authorized} quota={quota} quota_reset_at={quota_reset_at} mode={production_mode} niches={niches} token_path={token_path} token_exists={token_exists}".format(
                        creator_id=row["creator_id"], display_name=row["display_name"], enabled=row["enabled"],
                        runtime_enabled=row["runtime_enabled"], access_policy=row["access_policy"],
                        production_authorized=row["production_authorized"],
                        quota="unlimited" if row["quota_limit"] is None else row["quota_limit"],
                        quota_reset_at=row["quota_reset_at"], production_mode=row["production_mode"],
                        niches=str(row["niche"])[:500],
                        token_path=str(token), token_exists=bool(token and token.is_file())
                    )
                )
            system_row = db.execute("SELECT mode FROM system_state WHERE id=1").fetchone()
            output.append("SYSTEM_MODE " + (str(system_row["mode"]) if system_row else "missing"))
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='audit'").fetchone():
                audit_rows = db.execute("""
                    SELECT actor,event,details,created_at FROM audit
                    WHERE event LIKE 'creator_%'
                       OR details LIKE '%mythveil_creator%'
                    ORDER BY event_id DESC LIMIT 30
                """).fetchall()
                output.append("[RECENT CREATOR LIFECYCLE AUDIT]")
                if audit_rows:
                    for audit_row in audit_rows:
                        item = dict(audit_row)
                        detail = str(item.get("details") or "")[:320]
                        detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
                        detail = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+",
                                        r"\1\2[REDACTED]", detail)
                        output.append(
                            "AUDIT actor={actor} event={event} details={details} created_at={created_at}".format(
                                **{**item, "details": detail}
                            )
                        )
                else:
                    output.append("No matching lifecycle audit entries.")
            incident_rows = db.execute("""
                SELECT creator_id,incident_id,phase,source,summary,error_type,
                       error_detail,job_id,created_at
                FROM support_incidents WHERE status='open'
                ORDER BY creator_id,created_at
            """).fetchall()
            if incident_rows:
                for incident in incident_rows:
                    item = dict(incident)
                    detail = str(item.get("error_detail") or "")[-6000:]
                    detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
                    detail = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+",
                                    r"\1\2[REDACTED]", detail)
                    detail = detail[-2200:]
                    output.append(
                        "OPEN_INCIDENT creator={creator_id} incident={incident_id} "
                        "phase={phase} source={source} error={error_type} job={job_id} "
                        "created_at={created_at} summary={summary} detail={detail}".format(
                            **{**item, "detail": detail[:2200]}
                        )
                    )
            else:
                output.append("OPEN_INCIDENTS none")
            for incident in incident_rows:
                job_id = str(incident["job_id"] or "")
                if not re.fullmatch(r"mv_[A-Za-z0-9_-]{8,64}", job_id):
                    continue
                output.append("EXACT_JOB_TRACE incident=" + str(incident["incident_id"]) +
                              " job_id=" + job_id)
                for label, root in (
                    ("live", jobs_root),
                    ("how", home / "Mythveil" / "engine" / "how_jobs"),
                    ("whatif", home / "Mythveil" / "engine" / "whatif_jobs"),
                    ("why", home / "Mythveil" / "engine" / "why_jobs"),
                    ("trash", home / "Mythveil" / "engine" / "trash"),
                ):
                    candidate = root / job_id
                    safe_root = root.resolve()
                    try:
                        safe_candidate = candidate.resolve()
                        safe = safe_candidate.is_relative_to(safe_root)
                        exists = safe and candidate.is_dir() and not candidate.is_symlink()
                        output.append("JOB_LOCATION " + label + " exists=" + str(exists))
                        if exists:
                            manifest = candidate / "job.json"
                            output.append("JOB_MANIFEST " + label + " exists=" +
                                          str(manifest.is_file() and not manifest.is_symlink()))
                            if manifest.is_file() and not manifest.is_symlink():
                                try:
                                    job_data = json.loads(manifest.read_text(encoding="utf-8"))
                                    output.append("JOB_OWNER " + label + " creator_id=" +
                                                  str(job_data.get("creator_id")) +
                                                  " overall=" + str(job_data.get("overall_status")))
                                except (OSError, ValueError, TypeError):
                                    output.append("JOB_MANIFEST " + label + " unreadable")
                    except (OSError, ValueError, RuntimeError):
                        output.append("JOB_LOCATION " + label + " could_not_resolve")
            if incident_rows and jobs_root.is_dir() and not jobs_root.is_symlink():
                for incident in incident_rows:
                    if incident["job_id"] or not incident["created_at"]:
                        continue
                    incident_date = datetime.fromtimestamp(
                        float(incident["created_at"])
                    ).strftime("%Y%m%d")
                    candidates = []
                    try:
                        folders = list(jobs_root.iterdir())
                    except OSError:
                        folders = []
                    for folder in folders:
                        match = re.fullmatch(r"mv_(\d{8})_(\d{6})_(\d{6})", folder.name)
                        if not match or match.group(1) != incident_date:
                            continue
                        manifest = folder / "job.json"
                        if folder.is_symlink() or not folder.is_dir() or not manifest.is_file() or manifest.is_symlink():
                            continue
                        try:
                            job = json.loads(manifest.read_text(encoding="utf-8"))
                            if job.get("creator_id") != incident["creator_id"]:
                                continue
                            job_time = datetime.strptime(
                                match.group(1) + match.group(2), "%Y%m%d%H%M%S"
                            ).timestamp()
                            delta = abs(job_time - float(incident["created_at"]))
                            if delta > 12 * 60 * 60:
                                continue
                            stages = job.get("stages") or {}
                            script_status = (stages.get("script") or {}).get("status", "unknown")
                            script_file = (folder / "script" / "script.json").is_file()
                            candidates.append({
                                "job_id": folder.name,
                                "delta": int(delta),
                                "overall": str(job.get("overall_status") or "unknown")[:40],
                                "script": str(script_status)[:30],
                                "script_file": script_file,
                            })
                        except (OSError, ValueError, TypeError):
                            continue
                    candidates.sort(key=lambda item: item["delta"])
                    output.append(
                        "MISSING_JOB_CANDIDATES incident=" + str(incident["incident_id"])
                        + " creator=" + str(incident["creator_id"])
                        + " count=" + str(len(candidates))
                    )
                    for candidate in candidates[:8]:
                        output.append(
                            "JOB_CANDIDATE incident=" + str(incident["incident_id"])
                            + " job_id=" + candidate["job_id"]
                            + " delta_seconds=" + str(candidate["delta"])
                            + " overall=" + candidate["overall"]
                            + " script_stage=" + candidate["script"]
                            + " script_file=" + str(candidate["script_file"])
                        )
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='support_creator_notifications'").fetchone():
                rows = db.execute("""
                    SELECT c.creator_id,n.incident_id,n.status,n.attempts,
                           n.claimed_at,n.sent_at,n.last_error
                    FROM support_creator_notifications n
                    JOIN creators c ON c.creator_id=n.creator_id
                    ORDER BY n.created_at DESC LIMIT 30
                """).fetchall()
                output.append("[CREATOR RESUME NOTIFICATION OUTBOX]")
                if rows:
                    for row in rows:
                        item = dict(row)
                        item["last_error"] = str(item.get("last_error") or "")[:240]
                        output.append(
                            "RESUME_NOTIFICATION creator={creator_id} incident={incident_id} "
                            "status={status} attempts={attempts} claimed_at={claimed_at} "
                            "sent_at={sent_at} last_error={last_error}".format(**item)
                        )
                else:
                    output.append("No Creator resume notifications recorded.")
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='standalone_quota_usage'").fetchone():
                for row in db.execute("SELECT creator_id,status,COUNT(*) AS jobs FROM standalone_quota_usage GROUP BY creator_id,status ORDER BY creator_id,status"):
                    output.append("quota_usage creator={creator_id} status={status} jobs={jobs}".format(**dict(row)))
                for row in db.execute("""
                    SELECT job_id,creator_id,updated_at,work_active,work_phase,work_heartbeat
                    FROM standalone_quota_usage
                    WHERE status='running' ORDER BY creator_id,job_id
                """):
                    job_id, creator_id, updated_at, work_active, work_phase, work_heartbeat = row
                    manifest_path = home / "Mythveil" / "engine" / "jobs" / job_id / "job.json"
                    if not manifest_path.is_file() or manifest_path.is_symlink():
                        for pipeline_root in ("how_jobs", "whatif_jobs", "why_jobs"):
                            candidate = (
                                home / "Mythveil" / "engine" / pipeline_root
                                / job_id / "job.json"
                            )
                            if candidate.is_file() and not candidate.is_symlink():
                                manifest_path = candidate
                                break
                    try:
                        job = json.loads(manifest_path.read_text(encoding="utf-8"))
                        running_stages = [
                            name for name, stage in job.get("stages", {}).items()
                            if isinstance(stage, dict) and stage.get("status") == "running"
                        ]
                        outputs = job.get("outputs") or {}
                        approvals = job.get("approvals") or {}
                        script_path = manifest_path.parent / "script" / "script.json"
                        media_suffixes = {".png", ".jpg", ".jpeg", ".webp", ".wav", ".mp3", ".m4a", ".mp4", ".mov"}
                        generated_media = any(
                            item.is_file() and item.suffix.lower() in media_suffixes
                            for item in manifest_path.parent.rglob("*")
                        )
                        stages = job.get("stages") or {}
                        output.append(
                            "RUNNING_RESERVATION job_id={job_id} creator={creator_id} "
                            "pipeline={pipeline} updated_at={updated_at} work_active={work_active} phase={phase} "
                            "heartbeat={heartbeat} overall={overall} running_stages={running_stages} "
                            "research_status={research_status} script_status={script_status} "
                            "script_file={script_file} script_output={script_output} "
                            "source_count={source_count} narration_words={narration_words} "
                            "review_delivery={review_delivery} approvals={approvals} generated_media={generated_media}".format(
                                job_id=job_id, creator_id=creator_id, pipeline=job.get("pipeline", "standard"),
                                updated_at=updated_at, work_active=row["work_active"],
                                phase=row["work_phase"] or "none", heartbeat=row["work_heartbeat"],
                                overall=job.get("overall_status"), running_stages=",".join(running_stages) or "none",
                                research_status=(stages.get("research") or {}).get("status", "n/a"),
                                script_status=(stages.get("script") or {}).get("status", "n/a"),
                                script_file=script_path.is_file(), script_output=bool(outputs.get("script")),
                                source_count=outputs.get("source_count", "n/a"),
                                narration_words=outputs.get("narration_word_count", "n/a"),
                                review_delivery=outputs.get("script_review_delivery_status", "unrecorded"),
                                approvals=",".join(sorted(k for k,v in approvals.items() if v)) or "none",
                                generated_media=generated_media
                            )
                        )
                    except (OSError, ValueError) as exc:
                        output.append(
                            "RUNNING_RESERVATION job_id={job_id} creator={creator_id} "
                            "manifest=unavailable error={error}".format(
                                job_id=job_id, creator_id=creator_id, error=type(exc).__name__
                            )
                        )
    except Exception as exc:
        output.append("Registry inspection failed: " + type(exc).__name__ + ": " + str(exc)[:250])
    queue_db_path = home / "Mythveil" / "engine" / "model_queue.sqlite3"
    output.append("\n[MODEL QUEUE WAITERS — READ ONLY]")
    if queue_db_path.is_file() and not queue_db_path.is_symlink():
        try:
            queue_db = sqlite3.connect("file:" + str(queue_db_path) + "?mode=ro", uri=True, timeout=3)
            queue_rows = queue_db.execute(
                "SELECT queue_id,resource,owner_pid,created_at FROM model_queue ORDER BY resource,queue_id LIMIT 40"
            ).fetchall()
            queue_db.close()
            now = time.time()
            if queue_rows:
                for queue_id, resource, owner_pid, created_at in queue_rows:
                    output.append(
                        "MODEL_QUEUE id={id} resource={resource} owner_pid={pid} age_seconds={age}".format(
                            id=queue_id, resource=str(resource)[:140], pid=owner_pid,
                            age=max(0, int(now - float(created_at)))
                        )
                    )
            else:
                output.append("No queued model calls.")
        except Exception as exc:
            output.append("Model queue inspection failed: " + type(exc).__name__ + ": " + str(exc)[:180])
    else:
        output.append("Model queue database unavailable.")
    for log_name in (
        "creator-supervisor.log", "admin-service.log",
        "creators/mythveil_creator.log", "creators/creator_2.log",
    ):
        log_path = home / "Mythveil" / "logs" / log_name
        output.append("\\n[RELEVANT LOG TAIL " + log_name + "]")
        try:
            stat = log_path.stat()
            output.append("log_mtime=" + time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(stat.st_mtime)))
            lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            selected = [
                line for line in lines[-150:]
                if any(word in line.lower() for word in
                       ("reload", "drain", "incident", "notification", "error", "failed", "started", "start ", "identity verified", "online", "retention notice"))
            ][-12:]
            for line in selected:
                line = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", line)
                line = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+",
                              r"\1\2[REDACTED]", line)
                output.append(line[:500])
            if not selected:
                output.append("No matching operational lines in recent log tail.")
        except OSError as exc:
            output.append("Log unavailable: " + type(exc).__name__)
    creator_logs = home / "Mythveil" / "logs" / "creators"
    output.append("\\n[PER-CREATOR IDENTITY AND NOTIFICATION LOGS]")
    if creator_logs.is_dir() and not creator_logs.is_symlink():
        for log_path in sorted(creator_logs.glob("*.log")):
            try:
                lines = log_path.read_text(encoding="utf-8", errors="replace").splitlines()
                selected = [
                    line for line in lines[-300:]
                    if any(word in line.lower() for word in
                           ("identity verified", "identity mismatch", "resume notification",
                            "notification loop", "error", "failed", "creator start"))
                ][-60:]
                output.append("CREATOR_LOG " + log_path.stem)
                for line in selected:
                    line = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", line)
                    line = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+",
                                  r"\1\2[REDACTED]", line)
                    output.append(line[:500])
                if not selected:
                    output.append("No matching identity/notification events in recent log tail.")
            except OSError as exc:
                output.append("CREATOR_LOG " + log_path.stem + " unavailable: " + type(exc).__name__)
    else:
        output.append("Per-Creator log directory unavailable.")
    for label, folder in (
        ("default_creator_inbox", home / "Mythveil" / "creator" / "inbox"),
        ("default_creator_drafts", home / "Mythveil" / "creator" / "drafts"),
    ):
        output.append("\n[" + label.upper() + " INVENTORY]")
        if folder.is_dir() and not folder.is_symlink():
            for item in sorted(folder.iterdir()):
                try:
                    kind = "dir" if item.is_dir() else "file"
                    size = item.stat().st_size if item.is_file() else 0
                    output.append(f"{item.name} type={kind} bytes={size}")
                except OSError:
                    output.append(item.name + " unreadable")
        else:
            output.append("missing")
    output.append("\n[JOB OWNERSHIP COUNTS]")
    try:
        counts = {}
        jobs_root = home / "Mythveil" / "engine" / "jobs"
        if jobs_root.is_dir():
            for folder in jobs_root.iterdir():
                manifest = folder / "job.json"
                if not folder.is_dir() or folder.is_symlink() or not manifest.is_file() or manifest.is_symlink():
                    continue
                try:
                    owner = json.loads(manifest.read_text(encoding="utf-8")).get("creator_id") or "unassigned"
                    counts[owner] = counts.get(owner, 0) + 1
                except (OSError, ValueError):
                    counts["unreadable"] = counts.get("unreadable", 0) + 1
        for owner, count in sorted(counts.items()):
            output.append("creator_id=" + str(owner) + " jobs=" + str(count))
    except Exception as exc:
        output.append("Job inventory failed: " + type(exc).__name__ + ": " + str(exc)[:200])
    jarvis_log = home / ".cache" / "mythveil-jarvis" / "jarvis-service.log"
    output.append("\\n[JARVIS SERVICE LOG TAIL]")
    try:
        lines = jarvis_log.read_text(encoding="utf-8", errors="replace").splitlines()[-180:]
        for line in lines[-80:]:
            line = re.sub(r"(?i)Bearer\\s+\\S+", "Bearer [REDACTED]", line)
            line = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\\s*[:=]\\s*)\\S+",
                          r"\\1\\2[REDACTED]", line)
            output.append(line[:500])
        if not lines:
            output.append("Jarvis log is empty.")
    except OSError as exc:
        output.append("Jarvis log unavailable: " + type(exc).__name__)
    return "\n".join(output)[:26000]
def sync_manual_copy() -> str:
    source = ROOT / "manuals" / "PROJECT_MASTER_MANUAL.json"
    downloads_link = Path.home() / "storage" / "downloads"
    target = downloads_link / "PROJECT_MASTER_MANUAL.json"
    if source.is_symlink() or not source.is_file():
        raise AgentError("Project master manual is missing or unsafe.")
    if not downloads_link.exists():
        raise AgentError("Downloads directory is unavailable.")
    if downloads_link.is_symlink():
        downloads = downloads_link.resolve(strict=True)
        allowed = {
            Path("/storage/emulated/0/Download").resolve(strict=False),
            Path("/sdcard/Download").resolve(strict=False),
            Path("/storage/self/primary/Download").resolve(strict=False),
        }
        if downloads not in allowed or not downloads.is_dir():
            raise AgentError("Downloads symlink does not resolve to Android's standard Download folder.")
        target = downloads / "PROJECT_MASTER_MANUAL.json"
    else:
        downloads = downloads_link
        if not downloads.is_dir() or downloads.resolve() != downloads:
            raise AgentError("Downloads directory is unavailable or unsafe.")
    if target.is_symlink():
        raise AgentError("Downloads manual target is a symbolic link.")
    body = source.read_text(encoding="utf-8")
    target.write_text(body, encoding="utf-8")
    if target.read_text(encoding="utf-8") != body:
        raise AgentError("Downloads manual copy verification failed.")
    return "Project master manual synced and byte-for-byte verified at ~/storage/downloads/PROJECT_MASTER_MANUAL.json."
def delete_ai_ani_temp_clone() -> str:
    target = (Path.home() / "tmp_ai_ani_inspect").resolve()
    expected = Path.home().resolve() / "tmp_ai_ani_inspect"
    if target != expected or target.parent != Path.home().resolve():
        raise AgentError("Temporary clone path verification failed")
    if not target.exists():
        return "The temporary AI-Ani-Studio folder was already absent."
    if target.is_symlink() or not target.is_dir():
        raise AgentError("Refusing to remove a non-directory or symbolic-link target")
    known = (target / ".git").is_dir() or (target / "AI-Ani-Studio-Android-v0.2").is_dir() or (target / "app").is_dir()
    if not known:
        raise AgentError("Folder contents do not match the expected temporary clone; nothing removed")
    shutil.rmtree(target)
    if target.exists():
        raise AgentError("Removal did not complete")
    return "Removed the entire ~/tmp_ai_ani_inspect folder, including the cloned repository, extracted app folders, and ZIP/archive files."
def legacy_cleanup() -> tuple[int, str]:
    removed, absent, notes = [], [], []
    def unlink(relative):
        p = ROOT / relative
        if p.is_symlink():
            raise AgentError("Unsafe legacy symlink: " + relative)
        if not p.exists():
            absent.append(relative)
            return
        if not p.is_file() or not p.resolve().is_relative_to(ROOT.resolve()):
            raise AgentError("Unsafe legacy file: " + relative)
        p.unlink()
        removed.append(relative)
    def rmtree(p, label):
        if p.is_symlink():
            raise AgentError("Unsafe legacy directory symlink: " + label)
        if not p.exists():
            absent.append(label)
            return
        if not p.is_dir() or not p.resolve().is_relative_to(ROOT.resolve()):
            raise AgentError("Unsafe legacy directory: " + label)
        shutil.rmtree(p)
        removed.append(label)
    notes.append(delete_ai_ani_temp_clone())
    files = (
        "engine/pipeline/termux_renderer.py", "engine/pipeline/animator_3d.py",
        "engine/pipeline/storyboard_3d.py", "engine/pipeline/android_renderer.py",
        "engine/pipeline/voices.py", "engine/config/voice_roles.json",
        "engine/config/voice_rotation.json", "engine/config/voices.json",
        "tests/legacy_3d_animator/test_animator_3d.py",
        "tests/legacy_native_renderer/test_termux_renderer_environment.py",
        "tests/legacy_native_renderer/test_termux_renderer_handoff.py",
        "tests/test_termux_renderer_animation.py", ".github/workflows/synfig-smoke.yml",
        "manuals/PROJECT_MASTER_MANUAL_2026-11-05_ARCHIVE.md",
        "manuals/PROJECT_MASTER_MANUAL_LEGACY_20261104.md",
                "tools/apply_animation_coordinate_fix.py",
    )
    for relative in files:
        unlink(relative)
    for relative in ("engine/native_renderer", "tmp/android_renderer_test"):
        rmtree(ROOT / relative, relative)
    previews = ROOT / "engine" / "previews"
    if previews.is_dir() and not previews.is_symlink():
        for p in previews.glob("mythveil_procedural_2d_preview_*.mp4"):
            if p.is_symlink() or not p.is_file():
                raise AgentError("Unsafe obsolete preview: " + str(p))
            p.unlink()
            removed.append(str(p.relative_to(ROOT)))
    for relative in ("tests/legacy_3d_animator", "tests/legacy_native_renderer", "manuals/backups"):
        p = ROOT / relative
        if p.is_symlink():
            raise AgentError("Unsafe legacy folder symlink: " + relative)
        if p.is_dir():
            try:
                p.rmdir()
                removed.append(relative + " (empty)")
            except OSError:
                pass
    active_piper = []
    for entry in Path("/proc").iterdir() if Path("/proc").is_dir() else []:
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            cmd = entry.joinpath("cmdline").read_bytes()[:2048].replace(bytes([0]), b" ").decode("utf-8", "replace").casefold()
            if "piper" in cmd:
                active_piper.append("pid=" + entry.name)
        except (OSError, PermissionError):
            continue
    if active_piper:
        notes.append("Piper package/models held because a Piper process is active.")
    else:
        for root in (ROOT / "models" / "voices", Path.home() / "models" / "voices"):
            if root.is_symlink():
                raise AgentError("Unsafe voice-model root: " + str(root))
            if not root.is_dir():
                absent.append(str(root))
                continue
            for model in root.rglob("*.onnx"):
                if model.is_symlink() or not model.is_file():
                    raise AgentError("Unsafe Piper model: " + str(model))
                config = model.with_name(model.name + ".json")
                model.unlink()
                removed.append(str(model))
                if config.is_symlink():
                    raise AgentError("Unsafe Piper config: " + str(config))
                if config.is_file():
                    config.unlink()
                    removed.append(str(config))
            for folder in sorted((x for x in root.rglob("*") if x.is_dir() and not x.is_symlink()),
                                 key=lambda x: len(x.parts), reverse=True):
                try:
                    folder.rmdir()
                except OSError:
                    pass
            try:
                root.rmdir()
                removed.append(str(root) + " (empty)")
            except OSError:
                pass
        pkg = shutil.which("pkg")
        installed = set()
        if pkg:
            listing = subprocess.run([pkg, "list-installed"], cwd=ROOT, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30, check=False)
            for line in (listing.stdout or "").splitlines():
                name = line.strip().split("/", 1)[0].split()
                if name and name[0].casefold() in {"piper", "piper-tts", "synfig", "synfigstudio"}:
                    installed.add(name[0].casefold())
        for name in sorted(installed):
            result = subprocess.run([pkg, "uninstall", "-y", name], cwd=ROOT, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=180, check=False)
            if result.returncode == 0:
                removed.append("Termux package " + name)
            else:
                notes.append("Package uninstall failed " + name + ": " + (result.stdout or "")[-400:])
        try:
            import importlib.metadata
            names = {str(d.metadata.get("Name", "")).casefold().replace("_", "-")
                     for d in importlib.metadata.distributions()}
        except Exception:
            names = set()
        if "piper-tts" in names:
            result = subprocess.run([sys.executable, "-m", "pip", "uninstall", "-y", "piper-tts"],
                cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=180, check=False)
            if result.returncode == 0:
                removed.append("Python distribution piper-tts")
            else:
                notes.append("Python uninstall failed: " + (result.stdout or "")[-400:])
    pm = shutil.which("pm") or ("/system/bin/pm" if Path("/system/bin/pm").is_file() else None)
    package = "com.mythveil.renderertest"
    if pm:
        probe = subprocess.run([pm, "path", package], cwd=ROOT, text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30, check=False)
        if probe.returncode == 0 and "package:" in (probe.stdout or ""):
            result = subprocess.run([pm, "uninstall", "--user", "0", package], cwd=ROOT, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=90, check=False)
            if result.returncode == 0 and "success" in (result.stdout or "").casefold():
                removed.append("Android package " + package)
            else:
                notes.append("Android package uninstall failed: " + (result.stdout or "")[-400:])
        else:
            absent.append("Android package " + package)
    return 0, "\n".join(notes + [
        "REMOVED_COUNT=" + str(len(removed)),
        "REMOVED=" + json.dumps(removed, ensure_ascii=False),
        "ALREADY_ABSENT=" + json.dumps(absent, ensure_ascii=False),
        "ACTIVE_PIPER_PROCESSES=" + json.dumps(active_piper, ensure_ascii=False),
        "No backups or archives created; no services or production jobs stopped or restarted.",
    ])
def inspect_source_file(req: dict) -> tuple[int, str]:
    relative = req["path"]
    if relative not in WRITABLE_FILES and relative not in RETIRED_SOURCE_FILES:
        raise AgentError("Source inspection path is not allowlisted.")
    target = safe_path(relative)
    if target.is_symlink() or not target.is_file():
        raise AgentError("Source inspection target is missing, non-regular or unsafe.")
    remote_content = req["remote_content"]
    if not isinstance(remote_content, str) or len(remote_content.encode("utf-8")) > MAX_FILE_BYTES:
        raise AgentError("Supplied branch source exceeds the inspection size limit.")
    local_content = target.read_text(encoding="utf-8")
    local_sha = hashlib.sha256(local_content.encode("utf-8")).hexdigest()
    remote_sha = hashlib.sha256(remote_content.encode("utf-8")).hexdigest()
    # Large source files can make SequenceMatcher's full diff needlessly
    # expensive on-device. SHA-256 is authoritative for equality; reserve
    # human-readable diffs for smaller files only.
    if len(remote_content) <= 64 * 1024 and len(local_content) <= 64 * 1024:
        diff = list(difflib.unified_diff(
            remote_content.splitlines(), local_content.splitlines(),
            fromfile="branch/" + relative, tofile="device/" + relative,
            lineterm="",
        ))
    else:
        diff = []
    summary = [
        "PATH: " + relative,
        "MATCHES: " + str(local_sha == remote_sha),
        "BRANCH_SHA256: " + remote_sha,
        "DEVICE_SHA256: " + local_sha,
        "BRANCH_LINES: " + str(len(remote_content.splitlines())),
        "DEVICE_LINES: " + str(len(local_content.splitlines())),
        "DIFF_LINES: " + str(len(diff)),
        "DIFF_DETAIL: " + ("available" if len(remote_content) <= 64 * 1024 and len(local_content) <= 64 * 1024 else "skipped for large source; compare SHA-256 values"),
    ]
    if diff:
        summary.extend(diff[:100])
        if len(diff) > 100:
            summary.append("... diff truncated; no file was changed.")
    return 0, "\n".join(summary)
def inspect_job_artifacts(req: dict) -> tuple[int, str]:
    job_id = req["job_id"]
    roots = [
        ("jobs", (ROOT / "engine" / "jobs").resolve()),
        ("how_jobs", (ROOT / "engine" / "how_jobs").resolve()),
        ("whatif_jobs", (ROOT / "engine" / "whatif_jobs").resolve()),
        ("why_jobs", (ROOT / "engine" / "why_jobs").resolve()),
        ("trash", (ROOT / "engine" / "trash").resolve()),
    ]
    folder = None
    location = None
    for label, root in roots:
        candidate = root / job_id
        if root.is_symlink() or candidate.is_symlink() or not candidate.is_dir():
            continue
        if candidate.resolve().parent == root:
            folder = candidate
            location = label
            break
    if folder is None:
        # A failed-job cleanup may have removed the directory while the
        # support incident still holds the original renderer traceback.
        db_path = ROOT / "multibot" / "control.db"
        if db_path.is_symlink() or not db_path.is_file():
            raise AgentError("Job folder is missing and the support incident database is unavailable.")
        with sqlite3.connect(str(db_path), timeout=5) as db:
            db.row_factory = sqlite3.Row
            incidents = db.execute("""
                SELECT incident_id,creator_id,phase,summary,error_type,error_detail,
                       status,created_at
                FROM support_incidents
                WHERE job_id=?
                ORDER BY created_at DESC LIMIT 8
            """, (job_id,)).fetchall()
        if not incidents:
            raise AgentError("Job folder is missing and no retained support incident matches this job.")
        lines = [
            "JOB_ID: " + job_id,
            "JOB_FOLDER: missing from standard, How, What If, Why and trash roots",
            "RECOVERY_NOTE: job files were not found; diagnostics below are retained in support_incidents.",
        ]
        for row in incidents:
            lines.extend([
                "INCIDENT: " + str(row["incident_id"]),
                "CREATOR_ID: " + str(row["creator_id"]),
                "PHASE: " + str(row["phase"]),
                "STATUS: " + str(row["status"]),
                "SUMMARY: " + str(row["summary"]),
                "ERROR_TYPE: " + str(row["error_type"] or ""),
                "CREATED_AT: " + str(row["created_at"]),
                "FULL_ERROR_DETAIL_BEGIN",
                str(row["error_detail"] or "[No error detail retained]")[:6000],
                "FULL_ERROR_DETAIL_END",
            ])
        return 0, "\n".join(lines)
    allowed_names = {
        "job.json", "manifest.json", "script.json", "storyboard.json",
        "storyboard_3d.json", "error.json", "failure.json",
        "production_error.json", "research.json", "trash_record.json"
    }
    lines = ["JOB_ID: " + job_id, "FOLDER: " + str(folder),
             "LOCATION: " + str(location)]
    # Read-only lease diagnostics distinguish a live script retry from a stale
    # reservation that would otherwise hold Supervisor rotation indefinitely.
    db_path = ROOT / "multibot" / "control.db"
    try:
        if db_path.is_file() and not db_path.is_symlink():
            with sqlite3.connect(str(db_path), timeout=5) as db:
                db.row_factory = sqlite3.Row
                reservation = db.execute(
                    "SELECT creator_id,status,work_active,work_phase,work_heartbeat,updated_at "
                    "FROM standalone_quota_usage WHERE job_id=?",
                    (job_id,),
                ).fetchone()
            if reservation:
                now = time.time()
                heartbeat = reservation["work_heartbeat"]
                updated = reservation["updated_at"]
                lease = {
                    "creator_id": reservation["creator_id"],
                    "status": reservation["status"],
                    "work_active": reservation["work_active"],
                    "work_phase": reservation["work_phase"],
                    "heartbeat_age_seconds": (
                        round(now - float(heartbeat), 1) if heartbeat is not None else None
                    ),
                    "reservation_update_age_seconds": (
                        round(now - float(updated), 1) if updated is not None else None
                    ),
                }
                lines.append("QUOTA_WORK_RESERVATION: " + json.dumps(lease, ensure_ascii=False))
                open_incidents = db.execute(
                    "SELECT incident_id,job_id,status,blocks_creator,phase,summary "
                    "FROM support_incidents WHERE creator_id=? AND status='open' "
                    "ORDER BY created_at DESC LIMIT 12",
                    (reservation["creator_id"],),
                ).fetchall()
                incident_summary = [
                    {
                        "incident_id": row["incident_id"],
                        "job_id": row["job_id"],
                        "status": row["status"],
                        "blocks_creator": row["blocks_creator"],
                        "phase": row["phase"],
                        "summary": str(row["summary"] or "")[:240],
                    }
                    for row in open_incidents
                ]
                lines.append("OPEN_CREATOR_INCIDENTS: " + json.dumps(incident_summary, ensure_ascii=False)[:3500])
                system = db.execute(
                    "SELECT mode FROM system_state WHERE id=1"
                ).fetchone()
                creator = db.execute(
                    "SELECT enabled,access_policy,production_authorized,quota_limit,quota_reset_at "
                    "FROM creators WHERE creator_id=?",
                    (reservation["creator_id"],),
                ).fetchone()
                runtime = db.execute(
                    "SELECT enabled FROM bot_runtime WHERE bot_key=?",
                    ("creator:" + str(reservation["creator_id"]),),
                ).fetchone()
                quota_summary = {"admin_mode": system["mode"] if system else "unknown"}
                if creator:
                    quota_summary.update({
                        "creator_enabled": creator["enabled"],
                        "access_policy": creator["access_policy"],
                        "production_authorized": creator["production_authorized"],
                        "quota_limit": creator["quota_limit"],
                        "quota_reset_at": creator["quota_reset_at"],
                    })
                    used = db.execute(
                        "SELECT COUNT(*) FROM standalone_quota_usage WHERE creator_id=? "
                        "AND (status='running' OR (status='completed' AND enqueued_at>=?))",
                        (reservation["creator_id"], creator["quota_reset_at"]),
                    ).fetchone()
                    quota_summary["quota_used"] = used[0] if used else None
                quota_summary["runtime_enabled"] = runtime["enabled"] if runtime else 1
                lines.append("SCRIPT_RECOVERY_ACCESS: " + json.dumps(quota_summary, ensure_ascii=False))
    except Exception as exc:
        lines.append("QUOTA_WORK_RESERVATION: unavailable:" + type(exc).__name__)
    invalid_script = folder / "script" / "script.json.invalid"
    if invalid_script.is_file() and not invalid_script.is_symlink():
        try:
            invalid_data = json.loads(invalid_script.read_text(encoding="utf-8"))
            invalid_scenes = invalid_data.get("scenes") if isinstance(invalid_data, dict) else None
            schema_diag = {
                "top_level_keys": sorted(invalid_data.keys()) if isinstance(invalid_data, dict) else [],
                "director_plan_type": type(invalid_data.get("director_plan")).__name__ if isinstance(invalid_data, dict) else "missing",
                "director_native_project_type": type(invalid_data.get("director_native_project")).__name__ if isinstance(invalid_data, dict) else "missing",
                "scene_count": len(invalid_scenes) if isinstance(invalid_scenes, list) else None,
                "scenes": [],
            }
            if isinstance(invalid_scenes, list):
                special_visual_schema = any(
                    isinstance(scene, dict)
                    and ("visual_direction" in scene or "story_action" in scene)
                    for scene in invalid_scenes
                )
                schema_diag["scene_schema"] = (
                    "special_workflow_visual_direction" if special_visual_schema
                    else "creator_visual"
                )
                for number, scene in enumerate(invalid_scenes[:8], 1):
                    if not isinstance(scene, dict):
                        schema_diag["scenes"].append({"scene": number, "type": type(scene).__name__})
                        continue
                    visual = scene.get("visual")
                    visual_source = "visual"
                    if not isinstance(visual, dict):
                        visual = scene.get("visual_direction")
                        visual_source = "visual_direction" if isinstance(visual, dict) else "missing"
                    visual_dict = visual if isinstance(visual, dict) else {}
                    characters = visual_dict.get("characters")
                    props = visual_dict.get("props")
                    setting_value = (
                        visual_dict.get("setting") or visual_dict.get("environment")
                        or scene.get("environment") or scene.get("setting")
                    )
                    action_value = (
                        visual_dict.get("action") or scene.get("story_action")
                        or scene.get("action")
                    )
                    schema_diag["scenes"].append({
                        "scene": number,
                        "beat_present": bool(str(scene.get("beat", "")).strip()),
                        "narration_segment_present": bool(str(scene.get("narration_segment", "")).strip()),
                        "visual_type": type(visual).__name__,
                        "visual_source": visual_source,
                        "setting_present": bool(str(setting_value or "").strip()),
                        "action_present": bool(str(action_value or "").strip()),
                        "characters_type": "not_required" if special_visual_schema else type(characters).__name__,
                        "characters_count": None if special_visual_schema else (len(characters) if isinstance(characters, list) else None),
                        "props_type": "not_required" if special_visual_schema else type(props).__name__,
                        "props_count": None if special_visual_schema else (len(props) if isinstance(props, list) else None),
                    })
            lines.append("INVALID_SCRIPT_SCHEMA: " + json.dumps(schema_diag, ensure_ascii=False)[:3000])
        except Exception as exc:
            lines.append("INVALID_SCRIPT_SCHEMA: unavailable:" + type(exc).__name__)
    for name in sorted(allowed_names):
        item = folder / name
        if item.is_symlink():
            lines.append(name + ": symlink (not followed)")
        elif item.is_file():
            lines.append(name + ": " + str(item.stat().st_size) + " bytes")
            if name in {"job.json", "manifest.json", "error.json", "failure.json", "production_error.json", "trash_record.json"}:
                try:
                    data = json.loads(item.read_text(encoding="utf-8"))
                    if isinstance(data, dict):
                        safe_keys = ("job_id", "creator_id", "status", "overall_status",
                                     "stage", "phase", "error", "error_code", "created_at",
                                     "updated_at", "production_mode_snapshot",
                                     "source_type", "source_idea_id", "source_idea_url",
                                     "topic_source", "title", "niche", "recovery_state",
                                     "recovery_note", "last_error", "failure_reason",
                                     "failure", "retryable_error", "pipeline", "content_type",
                                     "video_profile", "target_duration_seconds",
                                     "min_duration_seconds", "max_duration_seconds",
                                     "target_duration_is_soft", "duration_policy_version",
                                     "narration_duration_seconds", "narration_word_count",
                                     "script_recovery_attempts", "script_recovery_last_attempt",
                                     "script_recovery_retry_after")
                        summary = {key: data[key] for key in safe_keys if key in data}
                        if name == "job.json":
                            summary["telegram_chat_id_present"] = bool(data.get("telegram_chat_id"))
                            stages = data.get("stages", {})
                            if isinstance(stages, dict):
                                summary["stages"] = {
                                    key: {
                                        "status": value.get("status"),
                                        "detail": str(value.get("detail", ""))[:350]
                                    }
                                    for key, value in stages.items()
                                    if isinstance(value, dict)
                                }
                            outputs = data.get("outputs", {})
                            if isinstance(outputs, dict):
                                summary["outputs"] = {
                                    key: outputs[key] for key in (
                                        "review_delivery_status", "review_delivery_error",
                                        "script_file", "script_status", "script_word_count",
                                        "render_status"
                                    ) if key in outputs
                                }
                                provider_meta = outputs.get("script_provider")
                                if isinstance(provider_meta, dict):
                                    summary["outputs"]["script_provider"] = {
                                        key: provider_meta[key] for key in (
                                            "provider", "model", "fallback_used",
                                            "cloud_attempts", "cloud_candidates_considered",
                                            "attempted_models"
                                        ) if key in provider_meta
                                    }
                                elif provider_meta is not None:
                                    summary["outputs"]["script_provider"] = str(provider_meta)[:120]
                        lines.append(name + "_SUMMARY: " + json.dumps(summary, ensure_ascii=False)[:12000])
                except Exception as exc:
                    lines.append(name + "_PARSE_ERROR: " + type(exc).__name__)
    for relative in ("script/script.json", "script/script.json.invalid", "audio/audio_timeline.json"):
        item = folder / relative
        if item.is_symlink():
            lines.append(relative + ": symlink (not followed)")
        elif item.is_file():
            try:
                data = json.loads(item.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    lines.append(relative + "_SUMMARY: invalid object")
                    continue
                if relative.startswith("script/"):
                    summary = {
                        key: data[key] for key in (
                            "title", "word_count", "target_duration_seconds",
                            "video_profile", "duration_policy_version"
                        ) if key in data
                    }
                    narration = data.get("narration")
                    if isinstance(narration, str):
                        summary["narration_word_count"] = len(narration.split())
                        summary["narration_characters"] = len(narration)
                    scenes = data.get("scenes")
                    summary["top_level_keys"] = sorted(data.keys())
                    director_plan = data.get("director_plan")
                    summary["director_plan_type"] = type(director_plan).__name__
                    if isinstance(director_plan, dict):
                        summary["director_plan_keys"] = sorted(director_plan.keys())
                    native_project = data.get("director_native_project")
                    summary["director_native_project_type"] = type(native_project).__name__
                    if isinstance(native_project, dict):
                        summary["director_native_project_keys"] = sorted(native_project.keys())
                    if isinstance(scenes, list):
                        summary["scene_count"] = len(scenes)
                        special_visual_schema = any(
                            isinstance(scene, dict)
                            and ("visual_direction" in scene or "story_action" in scene)
                            for scene in scenes
                        )
                        summary["scene_schema"] = (
                            "special_workflow_visual_direction" if special_visual_schema
                            else "creator_visual"
                        )
                        scene_contract = []
                        for number, scene in enumerate(scenes[:8], 1):
                            if not isinstance(scene, dict):
                                scene_contract.append({"scene": number, "type": type(scene).__name__})
                                continue
                            visual_value = scene.get("visual")
                            visual_source = "visual"
                            if not isinstance(visual_value, dict):
                                visual_value = scene.get("visual_direction")
                                visual_source = "visual_direction" if isinstance(visual_value, dict) else "missing"
                            visual_dict = visual_value if isinstance(visual_value, dict) else {}
                            characters = visual_dict.get("characters")
                            props = visual_dict.get("props")
                            setting_value = (
                                visual_dict.get("setting") or visual_dict.get("environment")
                                or scene.get("environment") or scene.get("setting")
                            )
                            action_value = (
                                visual_dict.get("action") or scene.get("story_action")
                                or scene.get("action")
                            )
                            scene_contract.append({
                                "scene": number,
                                "beat_type": type(scene.get("beat")).__name__,
                                "beat_present": bool(str(scene.get("beat", "")).strip()),
                                "narration_segment_type": type(scene.get("narration_segment")).__name__,
                                "narration_segment_words": len(str(scene.get("narration_segment", "")).split()),
                                "visual_type": type(visual_value).__name__,
                                "visual_source": visual_source,
                                "setting_present": bool(str(setting_value or "").strip()),
                                "action_present": bool(str(action_value or "").strip()),
                                "characters_type": "not_required" if special_visual_schema else type(characters).__name__,
                                "characters_count": None if special_visual_schema else (len(characters) if isinstance(characters, list) else None),
                                "props_type": "not_required" if special_visual_schema else type(props).__name__,
                                "props_count": None if special_visual_schema else (len(props) if isinstance(props, list) else None),
                            })
                        summary["scene_contract"] = scene_contract
                        if scenes and isinstance(scenes[0], dict):
                            summary["first_scene_keys"] = sorted(scenes[0].keys())
                            summary["first_scene_types"] = {
                                key: type(value).__name__ for key, value in scenes[0].items()
                            }
                            visual_value = scenes[0].get("visual")
                            if isinstance(visual_value, dict):
                                summary["first_scene_visual_keys"] = sorted(visual_value.keys())
                            summary["first_scene_sample"] = {
                                key: str(scenes[0][key])[:240]
                                for key in (
                                    "beat", "narration_segment", "visual",
                                    "setting", "action", "story_action",
                                    "visual_description", "description"
                                ) if key in scenes[0]
                            }
                    lines.append(relative + "_SUMMARY: " + json.dumps(summary, ensure_ascii=False)[:3000])
                else:
                    summary = {
                        key: data[key] for key in (
                            "duration_seconds", "sample_rate", "provider"
                        ) if key in data
                    }
                    segments = data.get("segments")
                    if isinstance(segments, list):
                        summary["segment_count"] = len(segments)
                    lines.append(relative + "_SUMMARY: " + json.dumps(summary, ensure_ascii=False)[:2000])
            except Exception as exc:
                lines.append(relative + "_PARSE_ERROR: " + type(exc).__name__)
    try:
        children = sorted(folder.iterdir(), key=lambda item: item.name)[:80]
        lines.append("CHILDREN: " + ", ".join(
            item.name + ("/" if item.is_dir() and not item.is_symlink() else "")
            for item in children
        ))
        reports_root = folder / "reports"
        if reports_root.is_dir() and not reports_root.is_symlink():
            report_items = []
            for item in sorted(reports_root.iterdir(), key=lambda value: value.name)[:30]:
                if item.is_symlink():
                    report_items.append(item.name + ": symlink")
                elif item.is_file():
                    report_items.append(item.name + ": " + str(item.stat().st_size) + " bytes")
            lines.append("REPORT_FILES: " + (" | ".join(report_items) if report_items else "(none)"))
        script_root = folder / "script"
        if script_root.is_dir() and not script_root.is_symlink():
            script_files = []
            for parent, dirs, files in os.walk(script_root, followlinks=False):
                parent_path = Path(parent)
                depth = len(parent_path.relative_to(script_root).parts)
                dirs[:] = sorted(
                    name for name in dirs
                    if not (parent_path / name).is_symlink()
                ) if depth < 2 else []
                for filename in sorted(files):
                    item = parent_path / filename
                    if item.is_symlink() or not item.is_file():
                        continue
                    rel = item.relative_to(folder).as_posix()
                    try:
                        size = item.stat().st_size
                        digest = hashlib.sha256(item.read_bytes()).hexdigest()
                    except OSError as exc:
                        script_files.append(rel + ": READ_ERROR " + type(exc).__name__)
                        continue
                    script_files.append(
                        rel + ": " + str(size) + " bytes sha256=" + digest
                    )
                    if item.suffix.lower() in {".json", ".txt", ".md"} and size <= 12000:
                        try:
                            preview = item.read_text(encoding="utf-8")[:1800]
                            lines.append("SCRIPT_TEXT " + rel + ": " + preview.replace("\n", " ")[:1800])
                        except (OSError, UnicodeError) as exc:
                            lines.append("SCRIPT_TEXT_ERROR " + rel + ": " + type(exc).__name__)
                    if len(script_files) >= 40:
                        break
                if len(script_files) >= 40:
                    break
            lines.append("SCRIPT_FILES: " + (" | ".join(script_files) if script_files else "(none)"))
        else:
            lines.append("SCRIPT_DIRECTORY: missing")

        # Renderer evidence is separate from the approved script and audio. Include
        # scene-project filenames, sizes and bounded structural summaries so a slow
        # native export can be diagnosed without dumping large project payloads.
        render_root = folder / "render"
        if render_root.is_dir() and not render_root.is_symlink():
            render_files = []
            scene_summaries = []
            for parent, dirs, names in os.walk(render_root, followlinks=False):
                parent_path = Path(parent)
                dirs[:] = sorted(
                    name for name in dirs
                    if not (parent_path / name).is_symlink()
                )
                for filename in sorted(names):
                    item = parent_path / filename
                    if item.is_symlink() or not item.is_file():
                        continue
                    relative = item.relative_to(folder).as_posix()
                    try:
                        size = item.stat().st_size
                    except OSError:
                        continue
                    render_files.append(relative + ": " + str(size) + " bytes")
                    if item.suffix.casefold() == ".json" and size <= 2 * 1024 * 1024:
                        try:
                            data = json.loads(item.read_text(encoding="utf-8"))
                        except (OSError, UnicodeError, json.JSONDecodeError):
                            continue
                        if not isinstance(data, dict):
                            continue
                        scenes = data.get("scenes")
                        if isinstance(scenes, list):
                            scene_summaries.append({
                                "file": relative,
                                "scene_count": len(scenes),
                                "scenes": [
                                    {
                                        key: scene.get(key)
                                        for key in ("scene_id", "duration_seconds", "frame_count", "environment", "story_action")
                                        if key in scene
                                    }
                                    for scene in scenes[:24] if isinstance(scene, dict)
                                ],
                            })
                    if len(render_files) >= 100:
                        break
                if len(render_files) >= 100:
                    break
            lines.append("RENDER_FILES: " + (" | ".join(render_files) if render_files else "(none)"))
            for summary in scene_summaries[:8]:
                lines.append("RENDER_SCENE_SUMMARY: " + json.dumps(summary, ensure_ascii=False)[:5000])
        else:
            lines.append("RENDER_DIRECTORY: missing")
    except OSError as exc:
        lines.append("CHILDREN_ERROR: " + type(exc).__name__)
    return 0, "\n".join(lines)[:7000]
def perform(req: dict) -> tuple[int, str]:
    action = req["action"]
    if action == "phonon_audio_make_mp3":
        if sys.platform != "android":
            raise AgentError("Audio conversion is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable.")
        downloads = (Path.home() / "storage" / "downloads").resolve()
        allowed = {Path("/storage/emulated/0/Download").resolve(strict=False),
                   Path("/sdcard/Download").resolve(strict=False),
                   Path("/storage/self/primary/Download").resolve(strict=False)}
        if downloads not in allowed or not downloads.is_dir():
            raise AgentError("Downloads link does not resolve to Android's standard Download folder.")
        source = downloads / "Mythveil-Phonon-Test-20261128-190408.wav"
        destination = downloads / "Mythveil-Phonon-Test-20261128-190408.mp3"
        if not source.is_file() or source.is_symlink():
            raise AgentError("Verified Phonon WAV is not present in Downloads.")
        if destination.exists() or destination.is_symlink():
            raise AgentError("MP3 already exists; refusing to overwrite.")
        ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
        if not ffmpeg or not ffprobe:
            raise AgentError("ffmpeg/ffprobe unavailable; WAV retained unchanged.")
        probe = run_bounded([ffprobe, "-v", "error", "-select_streams", "a:0",
                             "-show_entries", "stream=codec_name,sample_rate",
                             "-of", "default=noprint_wrappers=1", str(source)], timeout=20)
        if probe.returncode or "codec_name=pcm_s16le" not in probe.stdout or "sample_rate=24000" not in probe.stdout:
            raise AgentError("Source WAV failed format verification.")
        temp = destination.with_name(destination.name + ".partial.mp3")
        try:
            proc = run_bounded([ffmpeg, "-nostdin", "-hide_banner", "-loglevel", "error",
                                "-y", "-i", str(source), "-vn", "-codec:a", "libmp3lame",
                                "-b:a", "128k", "-ar", "24000", "-ac", "1", str(temp)], timeout=90)
            if proc.returncode:
                raise AgentError("FFmpeg conversion failed: " + (proc.stderr or proc.stdout)[:500])
            check = run_bounded([ffprobe, "-v", "error", "-select_streams", "a:0",
                                 "-show_entries", "stream=codec_name,sample_rate,channels",
                                 "-show_entries", "format=duration,size",
                                 "-of", "default=noprint_wrappers=1", str(temp)], timeout=20)
            if check.returncode or "codec_name=mp3" not in check.stdout:
                raise AgentError("MP3 validation failed; WAV retained.")
            os.replace(temp, destination)
            scan = shutil.which("termux-media-scan")
            if scan:
                run_bounded([scan, str(destination)], timeout=15)
            return 0, ("Playable MP3 created and verified: " + str(destination)
                       + "; bytes=" + str(destination.stat().st_size)
                       + "; " + check.stdout.strip() + "; original WAV retained.")
        finally:
            temp.unlink(missing_ok=True)
    if action == "phonon_audio_to_downloads":
        if sys.platform != "android":
            raise AgentError("Audio delivery is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable; grant Termux storage permission.")
        shared = shared_link.resolve()
        music = shared / "Music"
        source = music / "Mythveil-Phonon-Test-20261128-190408.wav"
        downloads_link = Path.home() / "storage" / "downloads"
        if not source.is_file() or source.is_symlink():
            raise AgentError("The exact Phonon sample was not found in Music/Mythveil.")
        if not downloads_link.exists():
            raise AgentError("Android Downloads folder is unavailable; grant Termux storage permission.")
        downloads = downloads_link.resolve()
        allowed = {
            Path("/storage/emulated/0/Download").resolve(strict=False),
            Path("/sdcard/Download").resolve(strict=False),
            Path("/storage/self/primary/Download").resolve(strict=False),
        }
        if downloads not in allowed or not downloads.is_dir():
            raise AgentError("Downloads link does not resolve to Android's standard Download folder.")
        destination = downloads / source.name
        if destination.exists() or destination.is_symlink():
            raise AgentError("A same-named sample already exists in Downloads; refusing to overwrite.")
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        temp = destination.with_name(destination.name + ".partial")
        try:
            with source.open("rb") as inp, temp.open("xb") as out:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            if temp.stat().st_size != source.stat().st_size or hashlib.sha256(temp.read_bytes()).hexdigest() != before:
                raise AgentError("Downloads copy verification failed; original sample preserved.")
            os.replace(temp, destination)
            if hashlib.sha256(destination.read_bytes()).hexdigest() != before:
                destination.unlink(missing_ok=True)
                raise AgentError("Final Downloads verification failed; original sample preserved.")
            source.unlink()
        finally:
            temp.unlink(missing_ok=True)
        return 0, ("Moved Phonon WAV to Android Downloads; path=" + str(destination)
                   + " bytes=" + str(destination.stat().st_size) + " sha256=" + before
                   + "; source removed only after byte-for-byte verification.")
    if action == "gallery_hide_mythveil":
        if sys.platform != "android":
            raise AgentError("Gallery protection is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.exists() or not shared_link.is_dir():
            raise AgentError("Termux shared-storage link is unavailable.")
        shared = shared_link.resolve()
        movies = shared / "Movies"
        expected_root = movies / "Mythveil"
        expected_root.mkdir(parents=True, exist_ok=True)
        if expected_root.is_symlink() or expected_root.resolve().parent != movies.resolve():
            raise AgentError("Mythveil Gallery folder failed path safety checks.")
        marker = expected_root / ".nomedia"
        if marker.exists() and marker.is_symlink():
            raise AgentError("Refusing to replace a symbolic-link .nomedia marker.")
        marker.write_text("Mythveil rendered videos must not be indexed by Android Gallery.\\n", encoding="utf-8")
        if not marker.is_file() or marker.is_symlink() or not marker.read_text(encoding="utf-8").startswith("Mythveil rendered videos"):
            raise AgentError("Android Gallery protection marker verification failed.")
        return 0, ("Android Gallery indexing disabled for " + str(expected_root)
                   + " via verified .nomedia marker. Existing videos preserved; "
                   "no media files deleted. Gallery-copy test actions disabled in automatic mode.")
    if action == "gallery_copy_existing":
        if sys.platform != "android":
            raise AgentError("Gallery delivery is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable; grant Termux storage permission.")
        shared = shared_link.resolve()
        wanted = "mythveil_20_second_illustrated_2d_test.mp4"
        search_roots = [shared / "Download", shared / "Downloads", shared / "Movies", shared / "DCIM", shared / "Documents"]
        matches = []
        for root in search_roots:
            if not root.is_dir() or root.is_symlink():
                continue
            direct = root / wanted
            if direct.is_file() and not direct.is_symlink():
                matches.append(direct)
            if root in (shared / "Download", shared / "Downloads"):
                for folder in root.iterdir():
                    if folder.is_dir() and not folder.is_symlink():
                        candidate = folder / wanted
                        if candidate.is_file() and not candidate.is_symlink():
                            matches.append(candidate)
        unique = list(dict.fromkeys(matches))
        if len(unique) != 1:
            found = "; ".join(str(p) for p in unique[:5]) or "no exact filename match in Downloads, Movies, DCIM or Documents"
            raise AgentError("Expected exactly one existing phone copy; found " + str(len(unique)) + ". " + found)
        source = unique[0]
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            raise AgentError("ffprobe unavailable; source was not copied.")
        probe = run_bounded([ffprobe, "-v", "error", "-show_entries", "format=duration:stream=codec_name,width,height,r_frame_rate", "-of", "default=noprint_wrappers=1", str(source)], cwd=source.parent, timeout=30)
        details = (probe.stdout or "").strip()
        required = ("codec_name=h264", "width=1080", "height=1920", "r_frame_rate=24/1", "duration=20.000000")
        if probe.returncode != 0 or not all(item in details for item in required):
            raise AgentError("Existing phone file failed 20-second video verification: " + details[:500])
        dest_dir = shared / "Movies" / "Mythveil"
        dest_dir.mkdir(parents=True, exist_ok=True)
        destination = dest_dir / "Mythveil-The-Gate-That-Breathed-20s.mp4"
        if destination.exists() or destination.is_symlink():
            raise AgentError("Gallery destination already exists; refusing to overwrite it.")
        temp = destination.with_suffix(".mp4.partial")
        try:
            with source.open("rb") as inp, temp.open("xb") as out:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            if temp.stat().st_size != source.stat().st_size:
                raise AgentError("Gallery copy size verification failed.")
            os.replace(temp, destination)
        finally:
            temp.unlink(missing_ok=True)
        verify = run_bounded([ffprobe, "-v", "error", "-show_entries", "format=duration:stream=codec_name,width,height,r_frame_rate", "-of", "default=noprint_wrappers=1", str(destination)], cwd=dest_dir, timeout=30)
        verified = (verify.stdout or "").strip()
        if verify.returncode != 0 or destination.stat().st_size != source.stat().st_size or not all(item in verified for item in required):
            destination.unlink(missing_ok=True)
            raise AgentError("Gallery copy failed verification and was removed. " + verified[:500])
        scanner = shutil.which("termux-media-scan")
        scan = "Android shared Movies media indexing"
        if scanner:
            scanned = run_bounded([scanner, str(destination)], cwd=dest_dir, timeout=30)
            scan = "termux-media-scan exit=" + str(scanned.returncode)
        return 0, ("Copied existing phone video to Gallery folder; source=" + str(source) + " gallery_path=" + str(destination) + " bytes=" + str(destination.stat().st_size) + " ffprobe=" + verified.replace("\n", "; ") + " indexing=" + scan)
    if action == "gallery_write_base64":
        if sys.platform != "android":
            raise AgentError("Gallery delivery is supported only on Android.")
        try:
            payload = base64.b64decode(req["video_base64"], validate=True)
        except Exception as exc:
            raise AgentError("Gallery video payload is not valid base64.") from exc
        if len(payload) != req["byte_count"]:
            raise AgentError("Gallery video byte count does not match the request.")
        digest = hashlib.sha256(payload).hexdigest()
        if digest != req["sha256"]:
            raise AgentError("Gallery video SHA-256 does not match the request.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable; storage permission is required.")
        movies = shared_link.resolve() / "Movies"
        movies.mkdir(parents=True, exist_ok=True)
        dest_dir = movies / "Mythveil"
        dest_dir.mkdir(parents=True, exist_ok=True)
        if not os.access(dest_dir, os.W_OK):
            raise AgentError("Android shared Movies folder is not writable.")
        destination = dest_dir / req["filename"]
        if destination.exists() or destination.is_symlink():
            raise AgentError("Refusing to overwrite an existing Gallery file.")
        temp = destination.with_suffix(".mp4.partial")
        try:
            with temp.open("xb") as output:
                output.write(payload)
                output.flush()
                os.fsync(output.fileno())
            if temp.stat().st_size != req["byte_count"] or hashlib.sha256(temp.read_bytes()).hexdigest() != digest:
                raise AgentError("Temporary Gallery video failed byte/hash verification.")
            os.replace(temp, destination)
        finally:
            try:
                temp.unlink()
            except FileNotFoundError:
                pass
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            destination.unlink(missing_ok=True)
            raise AgentError("ffprobe unavailable; unverified Gallery copy removed.")
        probe = run_bounded([ffprobe, "-v", "error", "-show_entries",
                             "format=duration:stream=codec_name,width,height,r_frame_rate",
                             "-of", "default=noprint_wrappers=1", str(destination)],
                            cwd=dest_dir, timeout=30)
        details = (probe.stdout or "").strip()
        required = ("codec_name=h264", "width=1080", "height=1920", "r_frame_rate=24/1")
        if probe.returncode != 0 or not all(item in details for item in required) or "duration=20.000000" not in details:
            destination.unlink(missing_ok=True)
            raise AgentError("Gallery copy failed media verification; incomplete file removed. " + details[:500])
        scan = "Android shared Movies media indexing"
        scanner = shutil.which("termux-media-scan")
        if scanner:
            result = run_bounded([scanner, str(destination)], cwd=dest_dir, timeout=30)
            scan = "termux-media-scan exit=" + str(result.returncode) + " " + ((result.stdout or result.stderr or "").strip()[:200])
        return 0, ("Copied and verified 20-second 1080x1920 H.264 MP4. gallery_path="
                   + str(destination) + " bytes=" + str(destination.stat().st_size)
                   + " sha256=" + digest + " ffprobe=" + details.replace("\n", "; ")
                   + " indexing=" + scan)
    if action == "gallery_publish_inbox":
        if not os.environ.get("PREFIX", "").startswith("/data/data/com.termux/files/usr"):
            raise AgentError("Gallery delivery is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable; grant storage permission.")
        shared = shared_link.resolve()
        dest_dir = shared / "Movies" / "Mythveil"
        dest_dir.mkdir(parents=True, exist_ok=True)
        if dest_dir.is_symlink() or dest_dir.resolve().parent != (shared / "Movies").resolve():
            raise AgentError("Mythveil Gallery destination failed path safety checks.")
        marker = dest_dir / ".nomedia"
        if marker.is_symlink():
            raise AgentError("Refusing to remove a symbolic-link .nomedia marker.")
        fetched = run_bounded(["git", "fetch", "--no-tags", "origin", "phone-gallery-inbox"],
                              cwd=ROOT, timeout=180)
        if fetched.returncode != 0:
            raise AgentError("Could not fetch private phone-gallery inbox branch: " +
                             ((fetched.stderr or fetched.stdout or "").strip()[-700:]))
        media = (
            ("tools/phone-inbox/gallery_director_01.mp4",
             "Mythveil-The-Shared-Umbrella-Director-B10.mp4",
             2793242, "f9b5329ec7791b1fdfc2d1c91a44bf4caf79f073555f0e103a607b3ed789f652"),
            ("tools/phone-inbox/gallery_stickstage_01.mp4",
             "Mythveil-The-Shared-Umbrella-StickStage.mp4",
             8896523, "e720bb3a613422352918c48ea7d7da77e49d294a3183edeeb41829d049cb88c0"),
        )
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            raise AgentError("ffprobe is unavailable; refusing to publish unverified Gallery videos.")
        delivered = []
        for rel, filename, expected_size, expected_sha in media:
            raw = run_bounded(["git", "show", "FETCH_HEAD:" + rel], cwd=ROOT,
                              timeout=120, text=False)
            if raw.returncode != 0 or not isinstance(raw.stdout, bytes):
                raise AgentError("Private Gallery inbox file is missing: " + rel)
            payload = raw.stdout
            digest = hashlib.sha256(payload).hexdigest()
            if len(payload) != expected_size or digest != expected_sha:
                raise AgentError("Private Gallery inbox file failed size/SHA-256 verification: " + rel)
            destination = dest_dir / filename
            if destination.is_symlink():
                raise AgentError("Refusing symbolic-link Gallery destination: " + filename)
            if destination.exists():
                if destination.is_file() and destination.stat().st_size == expected_size and hashlib.sha256(destination.read_bytes()).hexdigest() == expected_sha:
                    delivered.append(filename + " (already present and verified)")
                    continue
                raise AgentError("Gallery destination exists with different content; preserving it: " + filename)
            temp = destination.with_suffix(".mp4.partial")
            try:
                with temp.open("xb") as output:
                    output.write(payload)
                    output.flush()
                    os.fsync(output.fileno())
                if temp.stat().st_size != expected_size or hashlib.sha256(temp.read_bytes()).hexdigest() != expected_sha:
                    raise AgentError("Temporary Gallery file failed size/SHA-256 verification: " + filename)
                os.replace(temp, destination)
            finally:
                temp.unlink(missing_ok=True)
            probe = run_bounded([ffprobe, "-v", "error", "-show_entries",
                                 "format=duration:stream=codec_name,width,height",
                                 "-of", "default=noprint_wrappers=1", str(destination)],
                                cwd=dest_dir, timeout=45)
            details = (probe.stdout or "").strip()
            if probe.returncode != 0 or "codec_name=h264" not in details:
                destination.unlink(missing_ok=True)
                raise AgentError("Gallery video failed fresh ffprobe verification and was removed: " + filename + " " + details[:350])
            delivered.append(filename + " (" + str(expected_size) + " bytes; SHA-256 verified; " +
                             details.replace("\\n", "; ") + ")")
        if marker.exists():
            marker.unlink()
        if marker.exists():
            raise AgentError("Could not remove .nomedia; Android Gallery indexing may remain disabled.")
        scanner = shutil.which("termux-media-scan")
        if scanner:
            for _, filename, _, _ in media:
                scanned = run_bounded([scanner, str(dest_dir / filename)], cwd=dest_dir, timeout=45)
                if scanned.returncode != 0:
                    raise AgentError("MediaStore scan failed for " + filename + ": " +
                                     ((scanned.stderr or scanned.stdout or "").strip()[:300]))
            indexing = "termux-media-scan completed for both videos"
        else:
            indexing = "files placed in shared Movies storage; Android MediaStore will index them"
        return 0, ("Published both verified Mythveil test videos to Android Gallery: " +
                   "; ".join(delivered) + "; gallery_path=" + str(dest_dir) +
                   "; removed .nomedia=" + str(not marker.exists()) + "; indexing=" + indexing)
    if action == "publish_local_sources":
        return 2, ("Blocked safely: bulk source publishing is disabled. "
                   "Use individually reviewed allowlisted file changes.")
    if action == "delete_ai_ani_temp_clone":
        return 0, delete_ai_ani_temp_clone()
    if action == "legacy_cleanup":
        return legacy_cleanup()
    if action == "rename_creator_display":
        creator_id = req["creator_id"]
        display_name = req["display_name"].strip()
        sys.path.insert(0, str(ROOT / "multibot"))
        import bridge as creator_bridge
        with creator_bridge.connect() as db:
            cursor = db.execute(
                "UPDATE creators SET display_name=? WHERE creator_id=?",
                (display_name, creator_id)
            )
            if cursor.rowcount != 1:
                raise AgentError("Creator registry row missing or not uniquely matched")
            row = db.execute(
                "SELECT creator_id,display_name FROM creators WHERE creator_id=?",
                (creator_id,)
            ).fetchone()
        return 0, f"Renamed Creator display name: {row['creator_id']} -> {row['display_name']}; internal Creator ID, bot token, folder, quota and history unchanged."
    if action == "restore_agent_admin_supervision":
        helper = ROOT / "tools" / "runit_adopt.py"
        if helper.is_symlink() or not helper.is_file():
            raise AgentError("Safe runit adoption helper is missing; no service files changed.")
        sys.path.insert(0, str(ROOT / "tools"))
        import runit_adopt
        prefix = Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr"))
        service_root = prefix / "var" / "service"
        sv = shutil.which("sv")
        runsv = shutil.which("runsv")
        if not sv or not runsv:
            raise AgentError("runit sv/runsv is unavailable; no service files changed.")
        roles = {
            "mythveil-agent": ("agent", "tools/mythveil_agent.py"),
            "mythveil-admin": ("admin", "admin_bot.py"),
            "mythveil-creator": ("creator", "MYTHVEIL_CREATOR_ADOPT_V1"),
        }
        existing = {}
        for service, (role, marker) in roles.items():
            pids = runit_adopt.find_role_pids(role, ROOT)
            if len(pids) != 1:
                raise AgentError("Refusing service handoff: " + role + " process count is "
                                 + str(len(pids)) + " (PIDs " + repr(pids) + ").")
            existing[role] = pids[0]
            service_dir = service_root / service
            run_file = service_dir / "run"
            if (not service_dir.is_dir() or run_file.is_symlink() or not run_file.is_file()
                    or not os.access(run_file, os.X_OK)):
                raise AgentError("Missing or unsafe service run file: " + str(run_file))
            original = run_file.read_text(encoding="utf-8")
            compatible = marker in original
            if role == "agent":
                compatible = compatible or (
                    'tools/runit_adopt.py" agent' in original
                    and '"$PREFIX/bin/python"' in original
                    and "termux-wake-lock" in original
                )
            elif role == "admin":
                compatible = compatible or (
                    'tools/runit_adopt.py" admin' in original
                    and "admin-service.log" in original
                    and 'cd "$HOME/Mythveil/admin/legacy_admin"' in original
                )
            elif role == "creator":
                compatible = compatible and 'tools/runit_adopt.py" creator' in original
            if not compatible:
                raise AgentError("Unexpected local service definition; preserving it: " + service)
        backup_root = Path.home() / ".cache" / "mythveil-agent" / "backups" / (
            "runit-adoption-" + time.strftime("%Y%m%dT%H%M%S") + "-" + str(os.getpid())
        )
        backup_root.mkdir(parents=True, exist_ok=False)
        # Keep the validated on-device wrappers byte-for-byte. In particular,
        # the Agent wrapper may use a pre-existing SSH-agent socket that must
        # not be silently replaced by a different socket during recovery.
        for service in roles:
            run_file = service_root / service / "run"
            backup = backup_root / service / "run"
            backup.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(run_file, backup)
            if backup.read_bytes() != run_file.read_bytes():
                raise AgentError("Service run-script backup verification failed: " + service)
        log_root = ROOT / "logs"
        log_root.mkdir(parents=True, exist_ok=True)
        started = []
        for service in roles:
            service_dir = service_root / service
            service_text = str(service_dir)
            def runsv_pids_for(path):
                found = []
                for entry in Path("/proc").iterdir():
                    if not entry.name.isdigit():
                        continue
                    try:
                        args = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace")
                    except OSError:
                        continue
                    if "runsv " + path in args:
                        found.append(int(entry.name))
                return sorted(set(found))
            pids = runsv_pids_for(service_text)
            if len(pids) > 1:
                raise AgentError("Multiple runsv supervisors already target " + service + ": " + repr(pids))
            if not pids:
                log_path = log_root / (service + "-runsv-recovery.log")
                with log_path.open("a", encoding="utf-8") as stream:
                    child = subprocess.Popen(
                        [runsv, service_text], cwd=str(ROOT), stdin=subprocess.DEVNULL,
                        stdout=stream, stderr=subprocess.STDOUT, start_new_session=True,
                        close_fds=True,
                    )
                started.append({"service": service, "runsv_pid": child.pid})
        deadline = time.time() + 45
        verified = {}
        while time.time() < deadline:
            verified.clear()
            for service, (role, _) in roles.items():
                status = subprocess.run(
                    [sv, "status", service], text=True, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, timeout=8, check=False,
                ).stdout or ""
                matches = runit_adopt.find_role_pids(role, ROOT)
                supervisors = runsv_pids_for(str(service_root / service))
                if status.startswith("run:") and len(matches) == 1 and len(supervisors) == 1:
                    verified[service] = {"service_status": status.strip(), "process_pid": matches[0],
                                         "runsv_pid": supervisors[0]}
            if len(verified) == len(roles):
                break
            time.sleep(1)
        if len(verified) != len(roles):
            raise AgentError("Agent/Admin runit handoff incomplete; existing processes were not killed. "
                             "verified=" + repr(verified) + "; started=" + repr(started)
                             + "; backups=" + str(backup_root))
        return 0, ("Agent and Admin isolated runsv supervision restored. Existing processes were adopted "
                   "without duplicate launches or termination. Verified=" + repr(verified)
                   + "; new_supervisors=" + repr(started) + "; original run scripts backed up at "
                   + str(backup_root) + ".")
    if action == "restart_creator_supervisor":
        db_path = ROOT / "multibot" / "control.db"
        with sqlite3.connect(str(db_path), timeout=10) as db:
            mode_row = db.execute("SELECT mode FROM system_state WHERE id=1").fetchone()
            now = time.time()
            active = db.execute("""
                SELECT creator_id,job_id,work_phase
                FROM standalone_quota_usage
                WHERE work_active=1 AND (
                    work_phase IS NULL OR work_phase!='trend_discovery'
                    OR work_heartbeat IS NULL OR work_heartbeat>=?
                )
                ORDER BY creator_id,job_id
            """, (now - 1200,)).fetchall()
        mode = mode_row[0] if mode_row else "unknown"
        if mode != "normal":
            raise AgentError("Creator Supervisor reload refused: system mode is not NORMAL.")
        if active:
            details = ", ".join(f"{row[0]}:{row[1]}:{row[2] or 'unknown'}" for row in active)
            raise AgentError("Creator Supervisor reload held until all active work drains: " + details)
        sv, runsv, runsvdir = shutil.which("sv"), shutil.which("runsv"), shutil.which("runsvdir")
        if not sv or not runsv:
            raise AgentError("runit sv/runsv command is unavailable; Supervisor was not started.")
        service = "mythveil-creator"
        service_dir = Path(os.environ.get("PREFIX", str(Path.home().parent / "usr"))) / "var" / "service" / service
        run_file = service_dir / "run"
        adopter = ROOT / "tools" / "runit_adopt.py"
        if (not service_dir.is_dir() or run_file.is_symlink()
                or (run_file.exists() and not run_file.is_file())
                or adopter.is_symlink() or not adopter.is_file()):
            raise AgentError("Creator service or safe adoption helper is missing/unsafe.")

        # The runit service child is a durable adopter. It can supervise an
        # already-running orphan without starting a second Supervisor or
        # killing the live Creator children.
        run_body = (
            "#!/data/data/com.termux/files/usr/bin/sh\n"
            "# MYTHVEIL_CREATOR_ADOPT_V1\n"
            "set -u\n"
            'cd "$HOME/Mythveil" || exit 1\n'
            'mkdir -p "$HOME/Mythveil/logs"\n'
            'exec >> "$HOME/Mythveil/logs/creator-supervisor.log" 2>&1\n'
            'exec "$PREFIX/bin/python" "$HOME/Mythveil/tools/runit_adopt.py" creator\n'
        )
        current_body = run_file.read_text(encoding="utf-8", errors="replace") if run_file.is_file() else ""
        if current_body != run_body:
            STATE_DIR.mkdir(parents=True, exist_ok=True)
            backup_root = STATE_DIR / "backups" / (
                "creator-service-run-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
                + "-" + str(os.getpid())
            )
            if run_file.is_file():
                backup = backup_root / "run"
                backup.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(run_file, backup)
                if backup.read_bytes() != run_file.read_bytes():
                    raise AgentError("Creator service run-script backup verification failed.")
            run_file.parent.mkdir(parents=True, exist_ok=True)
            temp_run = run_file.with_name("run.mythveil-adopt-tmp")
            temp_run.write_text(run_body, encoding="utf-8")
            os.chmod(temp_run, 0o700)
            os.replace(temp_run, run_file)
            print("Installed Creator runit adoption wrapper; prior service script backed up at "
                  + (str(backup_root / "run") if current_body else "not required"), flush=True)

        def matching_pids(needle):
            found = []
            try:
                entries = list(Path("/proc").iterdir())
            except OSError:
                return found
            for entry in entries:
                if not entry.name.isdigit():
                    continue
                try:
                    raw = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace")
                except OSError:
                    continue
                if needle in raw:
                    found.append(int(entry.name))
            return sorted(set(found))

        service_text = str(service_dir)
        before = subprocess.run([sv, "status", service], text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=10, check=False).stdout or ""
        before_match = re.search(r"\(pid\s+(\d+)\)", before)
        before_pid = before_match.group(1) if before_match and before.startswith("run:") else None
        wrapper_pids = matching_pids("runit_adopt.py creator")
        supervisor_pids = matching_pids("multibot/supervisor.py")
        if len(supervisor_pids) > 1:
            raise AgentError("Multiple Creator Supervisors exist; refusing adoption: " + repr(supervisor_pids))
        before_supervisor_pid = supervisor_pids[0] if len(supervisor_pids) == 1 else None
        if before_supervisor_pid is not None:
            try:
                os.kill(before_supervisor_pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            print("Requested graceful Supervisor drain for PID", before_supervisor_pid,
                  "; runit will relaunch one Supervisor.", flush=True)
        elif before_pid:
            # The service wrapper is active but the Supervisor is not yet
            # visible; allow the adopter to launch it and verify below.
            print("Creator adopter is active without a visible Supervisor; waiting for launch.",
                  flush=True)

        if not before_pid:
            # Service is down. Start only this service; the wrapper will launch
            # exactly one Supervisor after any stale process has exited.
            runsvdir_pids = matching_pids("runsvdir")
            runsv_pids = matching_pids("runsv " + service_text)
            if runsvdir_pids:
                up = subprocess.run([sv, "up", service], text=True,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=25, check=False)
                if up.returncode and "run:" not in (up.stdout or ""):
                    raise AgentError("Existing runsvdir could not bring up Creator adoption service: " + (up.stdout or "")[:400])
            elif not runsv_pids:
                log_dir = ROOT / "logs"
                log_dir.mkdir(parents=True, exist_ok=True)
                with (log_dir / "creator-runsv-recovery.log").open("a", encoding="utf-8") as stream:
                    child = subprocess.Popen([runsv, service_text], cwd=str(ROOT),
                        stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                        start_new_session=True, close_fds=True)
                print("Started isolated Creator runsv supervisor PID", child.pid, flush=True)

        deadline = time.time() + 90
        status = before
        service_pid = None
        wrapper_pids = []
        supervisor_pids = []
        while time.time() < deadline:
            check = subprocess.run([sv, "status", service], text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=10, check=False)
            status = check.stdout or ""
            match = re.search(r"\(pid\s+(\d+)\)", status)
            service_pid = match.group(1) if match and status.startswith("run:") else None
            wrapper_pids = matching_pids("runit_adopt.py creator")
            supervisor_pids = matching_pids("multibot/supervisor.py")
            supervisor_restarted = (
                len(supervisor_pids) == 1
                and (before_supervisor_pid is None or supervisor_pids[0] != before_supervisor_pid)
            )
            if (service_pid and len(wrapper_pids) == 1
                    and str(wrapper_pids[0]) == service_pid and supervisor_restarted):
                break
            time.sleep(1)
        supervisor_restarted = (
            len(supervisor_pids) == 1
            and (before_supervisor_pid is None or supervisor_pids[0] != before_supervisor_pid)
        )
        if (not service_pid or len(wrapper_pids) != 1 or str(wrapper_pids[0]) != service_pid
                or not supervisor_restarted):
            raise AgentError("Creator adoption service did not verify: runit_status="
                + status[:250] + "; service_pid=" + repr(service_pid)
                + "; wrapper_pids=" + repr(wrapper_pids)
                + "; old_Supervisor_pid=" + repr(before_supervisor_pid)
                + "; new_Supervisor_pids=" + repr(supervisor_pids)
                + ". Existing Creator processes were not force-killed.")
        return 0, ("Creator Supervisor gracefully reloaded and runit adoption verified. Service/wrapper PID="
            + service_pid + "; previous Supervisor PID=" + repr(before_supervisor_pid)
            + "; new single Supervisor PID=" + str(supervisor_pids[0])
            + "; Creator children remain under that Supervisor.")
    if action == "sync_manual_copy":
        return 0, sync_manual_copy()
    if action == "delete_named_incident_records":
        script = ROOT / "tools" / "delete_named_incident_records.py"
        if not script.is_file() or script.is_symlink():
            raise AgentError("Fixed incident cleanup script is missing or unsafe.")
        result = run_bounded(
            [sys.executable, str(script)], cwd=ROOT, timeout=60
        )
        output = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        if result.returncode:
            raise AgentError("Named incident cleanup failed: " + output[-1800:])
        return 0, output[-3500:] or "Named incident records deleted and verified."
    if action == "clear_creator_error_logs":
        script = ROOT / "tools" / "clear_creator_error_logs.py"
        if not script.is_file() or script.is_symlink():
            raise AgentError("Fixed Creator log cleanup script is missing or unsafe.")
        result = run_bounded(
            [sys.executable, str(script)], cwd=ROOT, timeout=60
        )
        output = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        if result.returncode:
            raise AgentError("Creator log cleanup failed: " + output[-1800:])
        return 0, output[-3500:] or "Creator logs archived and cleared."
    if action == "fast_forward_git_metadata":
        if run_git("branch", "--show-current") != BRANCH:
            raise AgentError("Refusing metadata fast-forward: current branch is not " + BRANCH)
        fetch_branch()
        old_head = run_git("rev-parse", "HEAD")
        remote_tip = run_git("rev-parse", f"origin/{BRANCH}")
        ancestor = subprocess.run(
            ["git", "merge-base", "--is-ancestor", old_head, remote_tip],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False
        )
        if ancestor.returncode != 0:
            raise AgentError("Refusing: local HEAD is not an ancestor of the remote branch.")
        index_path = Path(run_git("rev-parse", "--git-path", "index"))
        if not index_path.is_absolute():
            index_path = (ROOT / index_path).resolve()
        lock_path = index_path.with_name(index_path.name + ".lock")
        if lock_path.exists():
            raise AgentError("Refusing: Git index lock exists; another Git operation may be active.")
        if not index_path.is_file() or index_path.is_symlink():
            raise AgentError("Refusing: expected a regular Git index file is missing.")
        backup_dir = STATE_DIR / "index-backups"
        backup_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        index_backup = backup_dir / ("index-" + stamp + "-" + str(os.getpid()))
        shutil.copy2(index_path, index_backup)
        if index_backup.read_bytes() != index_path.read_bytes():
            raise AgentError("Git index backup verification failed; no refs were changed.")
        temp_index = index_path.with_name(index_path.name + ".fast-forward-" + str(os.getpid()))
        temp_env = os.environ.copy()
        temp_env["GIT_INDEX_FILE"] = str(temp_index)
        try:
            built = run_bounded(
                ["git", "read-tree", remote_tip], cwd=ROOT, env=temp_env,
                timeout=60, text=True
            )
            if built.returncode != 0 or not temp_index.is_file():
                raise AgentError("Could not build replacement index: " + str(built.stderr)[:800])
            moved = subprocess.run(
                ["git", "update-ref", "refs/heads/" + BRANCH, remote_tip, old_head],
                cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, check=False
            )
            if moved.returncode != 0:
                raise AgentError("Branch ref was not changed: " + moved.stderr[:800])
            try:
                os.replace(temp_index, index_path)
            except Exception:
                subprocess.run(
                    ["git", "update-ref", "refs/heads/" + BRANCH, old_head, remote_tip],
                    cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, check=False
                )
                shutil.copy2(index_backup, index_path)
                raise
        finally:
            try:
                temp_index.unlink()
            except FileNotFoundError:
                pass
        new_head = run_git("rev-parse", "HEAD")
        if new_head != remote_tip:
            raise AgentError("Post-check failed: branch ref does not equal fetched remote tip.")
        status_lines = run_git("status", "--porcelain", "--untracked-files=all").splitlines()
        return 0, (
            "SAFE FAST-FORWARD COMPLETE; no checkout, pull, reset, rebase, stash, or force operation. "
            "old_head=" + old_head[:12] + "; new_head=" + new_head[:12] +
            "; index_backup=" + str(index_backup) +
            "; preserved_worktree_status_entries=" + str(len(status_lines)) +
            "; working files and untracked files were not rewritten. "
            "Previously staged edits are preserved in the verified index backup and now appear as local working-tree changes."
        )
    if action == "status":
        sync_state = load_state()
        pending = sync_state.get("auto_sync_pending", [])
        pending = pending if isinstance(pending, list) else []
        sync_baseline = sync_state.get("auto_sync_commit", "uninitialized")
        remote_tip = run_git("rev-parse", f"origin/{BRANCH}")
        head = run_git("rev-parse", "HEAD")
        changed_paths = run_git(
            "diff", "--name-only", "--no-renames", "--diff-filter=AMT",
            f"{head}..{remote_tip}", "--"
        ).splitlines()
        exact_file_set = set(EXACT_FILES)
        allowlisted_changed_paths = [rel for rel in changed_paths if rel in exact_file_set]
        remote_only_changed_paths = [rel for rel in changed_paths if rel not in exact_file_set]
        mismatches = []
        checked = 0
        for rel in allowlisted_changed_paths:
            try:
                target = safe_path(rel)
            except AgentError:
                continue
            if target.is_symlink() or not target.is_file():
                mismatches.append(rel + " (missing/non-regular)")
                continue
            remote_file = run_bounded(
                ["git", "show", f"{remote_tip}:{rel}"], cwd=ROOT,
                timeout=20, text=False
            )
            if remote_file.returncode != 0 or not isinstance(remote_file.stdout, bytes):
                mismatches.append(rel + " (remote read failed)")
                continue
            checked += 1
            if target.read_bytes() != remote_file.stdout:
                mismatches.append(rel)
        sync_status = "current_for_allowlist" if not mismatches else "partial_for_allowlist"
        return 0, (f"Repository verified; branch={run_git('branch', '--show-current')}; "
                   f"local_git_head={head[:12]}; remote_source_commit={remote_tip[:12]}; "
                   f"auto_sync_baseline={str(sync_baseline)[:12]}; "
                   f"source_sync_status={sync_status}; "
                   f"pending_files={len(pending)}; "
                   f"pending_sample={pending[:40]}; "
                   f"last_sync_applied={sync_state.get('auto_sync_last_applied', [])[-40:]}; "
                   f"last_sync_checked_at={sync_state.get('auto_sync_last_checked_at', 'never')}; "
                   f"allowlisted_files_changed={len(allowlisted_changed_paths)}; "
                   f"allowlisted_files_checked={checked}; "
                   f"allowlisted_file_mismatches={mismatches[:60]}; "
                   f"remote_only_changes_excluded={len(remote_only_changed_paths)}; "
                   f"remote_only_change_sample={remote_only_changed_paths[:30]}; "
                   f"batch_limit={AUTO_SYNC_MAX_FILES}. No project code executed.")
    if action == "syntax_check":
        return syntax_check_remote_branch()
    if action == "pr_offline_test":
        return run_remote_offline_tests(BRANCH)
    if action == "provider_fallback_patch":
        p = subprocess.run([sys.executable, "tools/apply_provider_fallback_patch_v3.py"],
                           cwd=ROOT, text=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=120, check=False)
        lines = [line.strip() for line in p.stdout.splitlines() if line.strip()]
        return p.returncode, " | ".join(lines[-8:])[:1600] or "Provider fallback patch produced no output"
    if action == "start_creator_replacements":
        p = subprocess.run(
            [sys.executable, "tools/start_creator_replacements.py"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=3600, check=False
        )
        return p.returncode, p.stdout[-6500:] or "Replacement job runner produced no output."
    if action == "verify_jarvis_event":
        multibot_dir = str(ROOT / "multibot")
        if multibot_dir not in sys.path:
            sys.path.insert(0, multibot_dir)
        from multibot import jarvis_operations as jarvis_module
        with jarvis_module.connect() as db:
            row = db.execute(
                "SELECT phase FROM jarvis_events WHERE event_id=?",
                (req["event_id"],),
            ).fetchone()
        if not row or row[0] != "process_health":
            raise AgentError("This bounded verifier accepts only an exact process_health event.")
        result = jarvis_module.verify_manual_resolution(
            req["event_id"], jarvis_module.OWNER_ID
        )
        return 0, json.dumps(result, ensure_ascii=False, sort_keys=True)
    if action == "jarvis_operations_test":
        suites = (
            "tools/jarvis_tests.py",
            "tools/jarvis_operations_tests.py",
            "tools/bot_health_tests.py",
            "tools/telegram_runtime_tests.py",
            "tools/agent_queue_tests.py",
            "tools/source_integrity_tests.py",
        )
        results = []
        for script in suites:
            p = subprocess.run(
                [sys.executable, script], cwd=ROOT, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=180, check=False,
            )
            lines = [line.strip() for line in p.stdout.splitlines() if line.strip()]
            results.append(script + ": " + ("PASS" if p.returncode == 0 else "FAIL")
                           + " — " + (" | ".join(lines[-3:])[:650] or "no output"))
            if p.returncode != 0:
                break
        source_blobs = {
            "jarvis_operations": run_git("hash-object", "multibot/jarvis_operations.py"),
            "jarvis_operations_evidence": run_git("hash-object", "multibot/jarvis_operations_evidence.py"),
            "bridge": run_git("hash-object", "multibot/bridge.py"),
            "supervisor": run_git("hash-object", "multibot/supervisor.py"),
            "telegram_runtime": run_git("hash-object", "multibot/telegram_runtime.py"),
            "tests": run_git("hash-object", "tools/jarvis_operations_tests.py"),
            "manual": run_git("hash-object", "manuals/PROJECT_MASTER_MANUAL.json"),
        }
        hashes = "source_blobs=" + json.dumps(source_blobs, sort_keys=True)
        return (0 if all(": PASS" in item for item in results) else 1), hashes + "; " + " || ".join(results)[:2500]
    if action == "storage_audit":
        home = Path.home()
        prefix = Path(os.environ.get("PREFIX", ""))
        if not str(home).startswith("/data/data/com.termux/") or not str(prefix).startswith("/data/data/com.termux/"):
            raise AgentError("Storage audit is restricted to Termux private HOME and PREFIX.")
        targets = [("HOME", home), ("PREFIX", prefix)]
        lines = ["MYTHVEIL READ-ONLY STORAGE AUDIT",
                 "home=" + str(home), "prefix=" + str(prefix),
                 "free_bytes=" + str(shutil.disk_usage(home).free)]
        for label, path in targets:
            if not path.is_dir():
                lines.append(label + "_missing")
                continue
            try:
                result = subprocess.run(
                    ["du", "-x", "-k", "-d", "2", str(path)],
                    text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    timeout=180, check=False
                )
                entries = []
                for row in result.stdout.splitlines():
                    parts = row.split("\t", 1)
                    if len(parts) == 2 and parts[0].isdigit():
                        entries.append((int(parts[0]), parts[1]))
                entries.sort(reverse=True)
                lines.append(label + "_TOP_DIRECTORIES_KiB")
                lines.extend(str(size) + "\t" + name for size, name in entries[-25:][::-1])
                if result.returncode:
                    lines.append(label + "_du_exit=" + str(result.returncode))
            except Exception as exc:
                lines.append(label + "_du_error=" + type(exc).__name__)
        lines.append("No files opened, modified, deleted, or uploaded; directory sizes only.")
        return 0, "\n".join(lines)
    if action in {"tool_manager_audit", "tool_manager_install"}:
        prefix = os.environ.get("PREFIX", "")
        if not prefix.startswith("/data/data/com.termux/") or os.uname().machine not in {"aarch64", "arm64"}:
            raise AgentError("Tool manager requires Android Termux ARM64.")
        pkg = Path(prefix) / "bin" / "pkg"
        if not pkg.is_file():
            raise AgentError("Termux pkg manager is unavailable.")
        free = shutil.disk_usage(Path.home()).free
        available_ram = 0
        try:
            for line in Path("/proc/meminfo").read_text().splitlines():
                if line.startswith("MemAvailable:"):
                    available_ram = int(line.split()[1]) * 1024
                    break
        except OSError:
            pass
        if free < 1024 * 1024 * 1024 or (available_ram and available_ram < 350 * 1024 * 1024):
            raise AgentError("Tool manager held: insufficient free storage or available RAM.")
        packages = {
            "ffmpeg": ("ffmpeg",), "jq": ("jq",), "ripgrep": ("rg",),
            "fd": ("fd",), "tree": ("tree",), "sqlite": ("sqlite3",),
            "tmux": ("tmux",), "rsync": ("rsync",), "fzf": ("fzf",),
            "htop": ("htop",), "procps": ("ps",), "parallel": ("parallel",),
        }
        rows, missing = [], []
        for package, binaries in packages.items():
            found = [name for name in binaries if shutil.which(name)]
            rows.append(package + ": " + (", ".join(found) if found else "missing"))
            if not found:
                missing.append(package)
        node = shutil.which("node")
        npm = shutil.which("npm")
        node_version = subprocess.run([node, "--version"], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15).stdout.strip() if node else "missing"
        npm_version = subprocess.run([npm, "--version"], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15).stdout.strip() if npm else "missing"
        if action == "tool_manager_audit":
            lines = ["MYTHVEIL TOOL MANAGER AUDIT", "architecture=" + os.uname().machine,
                     "node=" + node_version, "npm=" + npm_version,
                     "free_storage_bytes=" + str(free), "available_ram_bytes=" + str(available_ram),
                     "installed_utilities=" + str(len(packages)-len(missing)) + "/" + str(len(packages)),
                     "missing_packages=" + (", ".join(missing) if missing else "none")]
            lines.extend(rows)
            lines.append("Read-only audit: no packages, services, settings, or production files changed.")
            return 0, "\n".join(lines)
        if not missing:
            return 0, "All reviewed Termux utilities are already installed. No changes made."
        ps = subprocess.run(["ps", "-A", "-o", "comm="], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
        active = [line.strip() for line in ps.stdout.splitlines() if any(token in line.casefold() for token in ("apt", "dpkg", "pkg"))]
        if active:
            return 2, "Install deferred: another Termux package-manager process is active: " + ", ".join(active[:8])
        install = run_bounded([str(pkg), "install", "-y", *missing], timeout=1800)
        _, still_missing = ([], [])
        for package, binaries in packages.items():
            if not any(shutil.which(name) for name in binaries):
                still_missing.append(package)
        summary = ["MYTHVEIL BATCH TOOL INSTALL", "requested=" + ", ".join(missing),
                   "pkg_exit=" + str(install.returncode),
                   "still_missing=" + (", ".join(still_missing) if still_missing else "none"),
                   "free_storage_after_bytes=" + str(shutil.disk_usage(Path.home()).free),
                   (install.stdout or "")[-3500:]]
        if install.returncode or still_missing:
            return 1, "\n".join(summary)
        return 0, "\n".join(summary) + "\nPASS: reviewed utilities installed; no services or production settings changed."
    if action == "zeroclaw_runtime_check":
        script = ROOT / "tools" / "zeroclaw_runtime_check.py"
        if not script.is_file() or script.is_symlink():
            raise AgentError("ZeroClaw runtime-check script is missing or unsafe.")
        result = run_bounded([sys.executable, str(script)], cwd=ROOT, timeout=600)
        output = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        return result.returncode, output[-4200:]
    if action == "openfilm_runtime_check":
        script = ROOT / "tools" / "openfilm_runtime_check.py"
        if not script.is_file() or script.is_symlink():
            raise AgentError("OpenFilm runtime-check script is missing or unsafe.")
        result = run_bounded([sys.executable, str(script)], cwd=ROOT, timeout=1500)
        output = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        return result.returncode, output[-4800:]
    if action == "candidate_browser_setup":
        if (not os.environ.get("PREFIX", "").startswith("/data/data/com.termux/")
                or os.uname().machine not in {"aarch64", "arm64"}):
            raise AgentError("Candidate browser setup requires 64-bit Android/Termux.")
        prefix = Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr"))
        pkg_path = prefix / "bin" / "pkg"
        if not pkg_path.is_file():
            raise AgentError("Termux pkg manager not found; no changes made.")
        if shutil.disk_usage(Path.home()).free < 4 * 1024 * 1024 * 1024:
            raise AgentError("Browser setup held: at least 4 GiB free storage is required.")
        meminfo = Path("/proc/meminfo").read_text(encoding="utf-8")
        available_line = next((line for line in meminfo.splitlines() if line.startswith("MemAvailable:")), "")
        available_kib = int(available_line.split()[1]) if available_line else 0
        if available_kib and available_kib < 700 * 1024:
            raise AgentError("Browser setup held: less than 700 MiB available RAM.")
        node, npm = shutil.which("node"), shutil.which("npm")
        if not node or not npm:
            raise AgentError("Browser setup held: existing Node.js and npm are required; this action will not replace the runtime.")
        node_check = run_bounded([node, "--version"], cwd=ROOT, timeout=15)
        node_match = re.fullmatch(r"v?(\d+)\.(\d+)\.(\d+)", (node_check.stdout or "").strip())
        if not node_match:
            raise AgentError("Could not verify the existing Node.js version; no package changes made.")
        node_major, node_minor, node_patch = map(int, node_match.groups())
        if node_major < 22 or (node_major == 22 and (node_minor < 2)):
            raise AgentError("OpenFilm requires Node.js 22.2 or newer; existing Node.js was left untouched.")
        repo_result = run_bounded([str(pkg_path), "install", "-y", "tur-repo", "x11-repo"], cwd=ROOT, timeout=420)
        repo_output = ((repo_result.stdout or "") + "\n" + (repo_result.stderr or "")).strip()[-1800:]
        if repo_result.returncode != 0:
            raise AgentError("Could not enable Termux TUR/X11 repositories: " + repo_output[-1200:])
        refresh = run_bounded([str(pkg_path), "update", "-y"], cwd=ROOT, timeout=420)
        refresh_output = ((refresh.stdout or "") + "\n" + (refresh.stderr or "")).strip()[-1800:]
        if refresh.returncode != 0:
            raise AgentError("Termux repository index refresh failed: " + refresh_output[-1200:])
        install = run_bounded([str(pkg_path), "install", "-y", "chromium"], cwd=ROOT, timeout=900)
        install_output = ((install.stdout or "") + "\n" + (install.stderr or "")).strip()[-3000:]
        install_output = "repository_refresh:\\n" + refresh_output[-900:] + "\n" + install_output
        if install.returncode != 0:
            raise AgentError("Browser/runtime package install failed (exit " + str(install.returncode) + "): " + install_output[-1800:])
        node, npm = shutil.which("node"), shutil.which("npm")
        browser = shutil.which("chromium-browser") or shutil.which("chromium") or shutil.which("headless_shell")
        if not node or not npm or not browser:
            raise AgentError("Package manager completed but Node/npm/Chromium verification is incomplete. " + install_output[-1200:])
        nv = run_bounded([node, "--version"], cwd=ROOT, timeout=15)
        pv = run_bounded([npm, "--version"], cwd=ROOT, timeout=15)
        bv = run_bounded([browser, "--version"], cwd=ROOT, timeout=30)
        if nv.returncode or pv.returncode or bv.returncode:
            raise AgentError("Installed runtime failed version verification. " + install_output[-1200:])
        node_match = re.match(r"^v?(\d+)\.(\d+)\.(\d+)", nv.stdout.strip())
        if not node_match:
            raise AgentError("Could not parse installed Node.js version: " + nv.stdout.strip())
        node_major, node_minor, node_patch = (int(value) for value in node_match.groups())
        node_supported = (
            node_major == 22 and (node_minor > 22 or (node_minor == 22 and node_patch >= 2))
        ) or 24 <= node_major < 27
        if not node_supported:
            raise AgentError(
                "Installed Node.js " + nv.stdout.strip()
                + " is outside the supported Node.js range (22.22.2+ or 24.x-26.x)."
            )
        smoke = run_bounded([browser, "--headless", "--no-sandbox", "--disable-dev-shm-usage",
                             "--disable-gpu", "--disable-software-rasterizer",
                             "--dump-dom", "data:text/html,<html><body>MYTHVEIL_BROWSER_OK</body></html>"],
                            cwd=ROOT, timeout=90)
        smoke_text = (smoke.stdout or "") + "\n" + (smoke.stderr or "")
        if smoke.returncode != 0 or "MYTHVEIL_BROWSER_OK" not in smoke_text:
            raise AgentError("Chromium installed but headless smoke test failed: " + smoke_text[-1600:])
        return 0, ("CANDIDATE RENDER ENVIRONMENT READY: Termux ARM64 Node/npm + headless Chromium installed and smoke-tested.\\n"
                   + "node=" + nv.stdout.strip() + " npm=" + pv.stdout.strip()
                   + " chromium=" + bv.stdout.strip() + "\n"
                   + "storage_free_after=" + str(shutil.disk_usage(Path.home()).free)
                   + " bytes\\n" + install_output[-1000:])
    if action == "osatura_build_test":
        if sys.platform != "android" or not shutil.which("cargo") or not shutil.which("rustc"):
            raise AgentError("OSATURA build test requires the verified Termux Rust toolchain on Android.")
        if not shutil.which("git"):
            raise AgentError("Git is required to fetch the pinned OSATURA source.")
        free = shutil.disk_usage(Path.home()).free
        if free < 3 * 1024 * 1024 * 1024:
            raise AgentError("OSATURA release build held: less than 3 GiB free storage.")
        meminfo = Path("/proc/meminfo").read_text(encoding="utf-8")
        available_line = next((line for line in meminfo.splitlines() if line.startswith("MemAvailable:")), "")
        available_kib = int(available_line.split()[1]) if available_line else 0
        if available_kib and available_kib < 400 * 1024:
            raise AgentError("OSATURA release build held: less than 400 MiB available RAM; existing debug binary is preserved.")
        commit = "e95d5d65b9ef2201a0df5f962fdc457a52c15ede"
        work = STATE_DIR / ("osatura-" + commit[:12])
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        if not work.exists():
            work.mkdir(parents=True)
            run_bounded(["git", "init"], cwd=work, timeout=20)
            run_bounded(["git", "remote", "add", "origin", "https://github.com/chiuta/osatura.git"], cwd=work, timeout=20)
            fetched = run_bounded(["git", "fetch", "--depth", "1", "origin", commit], cwd=work, timeout=240)
            if fetched.returncode != 0:
                raise AgentError("OSATURA source fetch failed: " + (fetched.stderr or fetched.stdout or "")[-1800:])
            checked = run_bounded(["git", "checkout", "--detach", "FETCH_HEAD"], cwd=work, timeout=60)
            if checked.returncode != 0:
                raise AgentError("OSATURA source checkout failed: " + (checked.stderr or checked.stdout or "")[-1800:])
        else:
            head = run_bounded(["git", "rev-parse", "HEAD"], cwd=work, timeout=20)
            if head.returncode != 0 or head.stdout.strip() != commit:
                raise AgentError("Pinned OSATURA cache exists but is not at the expected commit; preserving it without modification.")
        manifest = work / "osatura-cli" / "Cargo.toml"
        if not manifest.is_file():
            raise AgentError("Pinned OSATURA checkout is missing the CLI manifest.")
        env = os.environ.copy()
        env["CARGO_BUILD_JOBS"] = "1"
        env["CARGO_INCREMENTAL"] = "0"
        env["CARGO_PROFILE_DEV_DEBUG"] = "0"
        env["CARGO_PROFILE_RELEASE_DEBUG"] = "0"
        env["CARGO_PROFILE_RELEASE_CODEGEN_UNITS"] = "16"
        build = run_bounded(["cargo", "build", "--release", "--manifest-path", str(work / "Cargo.toml"), "-p", "osatura-cli", "--no-default-features", "--ignore-rust-version"], cwd=work, env=env, timeout=2400)
        build_log = ((build.stdout or "") + "\n" + (build.stderr or ""))[-6500:]
        if build.returncode != 0:
            raise AgentError("OSATURA optimized release CPU-only CLI build failed (exit " + str(build.returncode) + "). rustc=" + run_bounded([shutil.which("rustc"), "--version"], cwd=work, timeout=15).stdout.strip() + ". Build tail:\\n" + build_log[-4200:])
        binary = work / "target" / "release" / "osatura"
        if not binary.is_file():
            raise AgentError("Cargo reported success but the OSATURA CLI binary is missing.")
        def checked_command(args, timeout=180):
            result = run_bounded(args, cwd=work, env=env, timeout=timeout)
            if result.returncode != 0:
                raise AgentError("OSATURA test command failed: " + " ".join(map(str, args)) + " exit=" + str(result.returncode) + "\n" + ((result.stdout or "") + "\n" + (result.stderr or ""))[-2200:])
            return ((result.stdout or "") + "\n" + (result.stderr or "")).strip()
        version = checked_command([str(binary), "--version"], timeout=30)
        project = work / "walking-person.json"
        gif = work / "walking-person.gif"
        mp4 = work / "walking-person.mp4"
        still = work / "walking-person-frame.png"
        checked_command([str(binary), "demo-person", str(project)], timeout=60)
        validation = checked_command([str(binary), "check", str(project)], timeout=90)
        checked_command([str(binary), "render", str(project), "8", str(still)], timeout=180)
        checked_command([str(binary), "export", str(project), str(gif)], timeout=600)
        gif_size = gif.stat().st_size if gif.is_file() else 0
        still_size = still.stat().st_size if still.is_file() else 0
        if not gif_size or not still_size:
            raise AgentError("OSATURA rendered output validation failed: PNG or GIF missing/empty.")
        mp4_result = run_bounded([str(binary), "export", str(project), str(mp4)], cwd=work, env=env, timeout=600)
        mp4_log = ((mp4_result.stdout or "") + "\n" + (mp4_result.stderr or "")).strip()[-2200:]
        mp4_size = mp4.stat().st_size if mp4.is_file() else 0
        ffprobe = shutil.which("ffprobe")
        probe_text = "ffprobe=NOT_INSTALLED"
        if mp4_result.returncode == 0 and mp4_size and ffprobe:
            probe = run_bounded([ffprobe, "-v", "error", "-select_streams", "v:0", "-show_entries", "stream=codec_name,width,height,r_frame_rate,nb_frames", "-of", "default=noprint_wrappers=1", str(mp4)], cwd=work, timeout=60)
            probe_text = "ffprobe_exit=" + str(probe.returncode) + " " + (probe.stdout or probe.stderr or "").strip()[:1200]
        return 0, "OSATURA ANDROID ARM64 OPTIMIZED RELEASE BUILD AND RENDER TEST PASSED\\nsource_commit=" + commit + "\n" + version + "\n" + validation + "\\nPNG_bytes=" + str(still_size) + " GIF_bytes=" + str(gif_size) + "\\nMP4_exit=" + str(mp4_result.returncode) + " MP4_bytes=" + str(mp4_size) + "\n" + probe_text + "\\nMP4_log=" + mp4_log[-1200:] + "\\nworkspace=" + str(work) + "\\nBuild_log_tail:\\n" + build_log[-2200:]
    if action == "gallery_republish_agnes_test":
        if sys.platform != "android":
            raise AgentError("Gallery repair is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable.")
        shared = shared_link.resolve()
        source = shared / "Movies" / "Mythveil" / "TestVideos" / "Mythveil-Test-20261202-073608-e0cac34b.mp4"
        if not source.is_file() or source.is_symlink():
            raise AgentError("Agnes test MP4 is missing from its reported Gallery path.")
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            raise AgentError("ffprobe unavailable; refusing Gallery repair.")
        probe = run_bounded([ffprobe, "-v", "error", "-show_entries",
                             "format=duration:stream=codec_type,codec_name,width,height",
                             "-of", "json", str(source)], timeout=30)
        if probe.returncode:
            raise AgentError("Agnes MP4 failed fresh ffprobe verification.")
        data = json.loads(probe.stdout)
        video = next((x for x in data.get("streams", []) if x.get("codec_type") == "video"), None)
        duration = float(data.get("format", {}).get("duration") or 0)
        if not video or duration < 7.5 or duration > 8.5 or source.stat().st_size < 1000000:
            raise AgentError("Agnes MP4 failed duration/size/video-stream checks.")
        target_dir = shared / "Movies" / "Mythveil-TestVideos"
        target_dir.mkdir(parents=True, exist_ok=True)
        if (target_dir / ".nomedia").exists():
            raise AgentError("Destination folder contains .nomedia; refusing to hide the repaired video.")
        target = target_dir / source.name
        if target.exists() or target.is_symlink():
            raise AgentError("Repair destination already exists; refusing overwrite.")
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        temp = target.with_name(target.name + ".partial")
        try:
            with source.open("rb") as inp, temp.open("xb") as out:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            if temp.stat().st_size != source.stat().st_size or hashlib.sha256(temp.read_bytes()).hexdigest() != digest:
                raise AgentError("Gallery repair copy failed byte/hash verification.")
            os.replace(temp, target)
        finally:
            temp.unlink(missing_ok=True)
        scanner = shutil.which("termux-media-scan")
        if scanner:
            scan = run_bounded([scanner, str(target)], timeout=45)
            scan_detail = "termux-media-scan exit=" + str(scan.returncode) + " " + ((scan.stdout or scan.stderr or "").strip()[:300])
            if scan.returncode:
                raise AgentError("Copied video verified but media scan failed: " + scan_detail)
        else:
            scan = run_bounded(["am", "broadcast", "-a", "android.intent.action.MEDIA_SCANNER_SCAN_FILE",
                                "-d", target.as_uri()], timeout=30)
            scan_detail = "MEDIA_SCANNER_SCAN_FILE exit=" + str(scan.returncode) + " " + ((scan.stdout or scan.stderr or "").strip()[:300])
            if scan.returncode:
                raise AgentError("Copied video verified but Android media scan broadcast failed: " + scan_detail)
        return 0, ("AGNES TEST VIDEO RE-PUBLISHED OUTSIDE THE MYTHVEIL NOMEDIA TREE; "
                   "path=" + str(target) + " bytes=" + str(target.stat().st_size) +
                   " duration=" + str(duration) + " resolution=" + str(video.get("width")) + "x" + str(video.get("height")) +
                   " sha256=" + digest + " media_scan=" + scan_detail)
    if action == "test_pipeline":
        if sys.platform != "android":
            raise AgentError("Gallery delivery is supported only on Android.")
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable.")
        shared = shared_link.resolve()
        source = shared / "Movies" / "Mythveil" / "TestVideos" / "Mythveil-Test-20261202-073608-e0cac34b.mp4"
        if not source.is_file() or source.is_symlink():
            raise AgentError("The already-generated Agnes video is missing at its recorded path.")
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            raise AgentError("ffprobe unavailable; refusing to move an unverified video.")
        probe = run_bounded([ffprobe, "-v", "error", "-show_entries",
                             "format=duration:stream=codec_type,codec_name,width,height",
                             "-of", "json", str(source)], timeout=30)
        if probe.returncode:
            raise AgentError("Agnes video failed ffprobe verification: " + (probe.stderr or "")[:500])
        details = json.loads(probe.stdout)
        video = next((x for x in details.get("streams", []) if x.get("codec_type") == "video"), None)
        duration = float(details.get("format", {}).get("duration") or 0)
        if not video or duration < 7.5 or duration > 8.5 or source.stat().st_size < 1000000:
            raise AgentError("Agnes video failed size/duration/video-stream checks.")
        dest_dir = shared / "Movies" / "Mythveil-TestVideos"
        dest_dir.mkdir(parents=True, exist_ok=True)
        target = dest_dir / source.name
        if target.exists() or target.is_symlink():
            raise AgentError("Destination already exists; refusing to overwrite an existing Gallery video.")
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        temp = target.with_name(target.name + ".partial")
        try:
            with source.open("rb") as inp, temp.open("xb") as out:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            if temp.stat().st_size != source.stat().st_size or hashlib.sha256(temp.read_bytes()).hexdigest() != digest:
                raise AgentError("Gallery copy failed byte/hash verification.")
            os.replace(temp, target)
        finally:
            temp.unlink(missing_ok=True)
        scanner = shutil.which("termux-media-scan")
        if scanner:
            scanned = run_bounded([scanner, str(target)], timeout=45)
            scan_detail = "termux-media-scan exit=" + str(scanned.returncode)
            if scanned.returncode:
                raise AgentError("Video copied and verified, but media scan failed: " + scan_detail)
        else:
            scanned = run_bounded(["am", "broadcast", "-a", "android.intent.action.MEDIA_SCANNER_SCAN_FILE",
                                   "-d", target.as_uri()], timeout=30)
            scan_detail = "Android media scan broadcast exit=" + str(scanned.returncode)
            if scanned.returncode:
                raise AgentError("Video copied and verified, but media scan failed: " + scan_detail)
        return 0, ("AGNES VIDEO COPIED TO VISIBLE GALLERY FOLDER; source=" + str(source) +
                   " gallery_path=" + str(target) + " bytes=" + str(target.stat().st_size) +
                   " duration_seconds=" + str(duration) +
                   " resolution=" + str(video.get("width")) + "x" + str(video.get("height")) +
                   " sha256=" + digest + " media_scan=" + scan_detail)
    if action == "osatura_copy_to_gallery":
        if sys.platform != "android":
            raise AgentError("Gallery delivery is supported only on Android.")
        source = STATE_DIR / "osatura-e95d5d65b9ef" / "walking-person.mp4"
        if not source.is_file() or source.is_symlink():
            raise AgentError("Verified OSATURA MP4 is missing from the pinned test workspace; nothing copied.")
        source_size = source.stat().st_size
        if source_size < 10000 or source_size > 50 * 1024 * 1024:
            raise AgentError("OSATURA MP4 size is outside the safe delivery bounds; refusing delivery.")
        ffprobe = shutil.which("ffprobe")
        if not ffprobe:
            raise AgentError("ffprobe is unavailable; refusing to copy an unverified video.")
        probe = run_bounded([ffprobe, "-v", "error", "-select_streams", "v:0",
                             "-show_entries", "stream=codec_name,width,height,r_frame_rate,nb_frames",
                             "-of", "default=noprint_wrappers=1", str(source)], cwd=source.parent, timeout=30)
        probe_text = (probe.stdout or "").strip()
        if probe.returncode != 0 or not all(x in probe_text for x in
                ("codec_name=h264", "width=640", "height=480", "r_frame_rate=24/1", "nb_frames=32")):
            raise AgentError("Source MP4 failed fresh ffprobe verification: " + probe_text[:700])
        shared_link = Path.home() / "storage" / "shared"
        if not shared_link.is_dir() or not shared_link.exists():
            raise AgentError("Termux shared-storage link is unavailable. Run 'termux-setup-storage' once, allow file access, then retry.")
        shared = shared_link.resolve()
        movies = shared / "DCIM"
        movies.mkdir(parents=True, exist_ok=True)
        dest_dir = movies / "Mythveil"
        dest_dir.mkdir(parents=True, exist_ok=True)
        if not os.access(dest_dir, os.W_OK):
            raise AgentError("Android shared Movies folder is not writable. Check Termux storage permission.")
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        destination = dest_dir / ("Mythveil-OSATURA-walking-test-" + stamp + ".mp4")
        temp = destination.with_suffix(".mp4.partial")
        try:
            with source.open("rb") as inp, temp.open("xb") as out:
                shutil.copyfileobj(inp, out, 1024 * 1024)
                out.flush()
                os.fsync(out.fileno())
            if temp.stat().st_size != source_size:
                raise AgentError("Gallery copy size verification failed.")
            os.replace(temp, destination)
        finally:
            try:
                temp.unlink()
            except FileNotFoundError:
                pass
        verify = run_bounded([ffprobe, "-v", "error", "-select_streams", "v:0",
                              "-show_entries", "stream=codec_name,width,height,r_frame_rate,nb_frames",
                              "-of", "default=noprint_wrappers=1", str(destination)], cwd=dest_dir, timeout=30)
        if verify.returncode != 0 or (destination.stat().st_size != source_size):
            raise AgentError("Copied Gallery MP4 failed destination verification.")
        scan = "MediaStore indexing relies on Android shared Movies storage."
        scanner = shutil.which("termux-media-scan")
        if scanner:
            scanned = run_bounded([scanner, str(destination)], cwd=dest_dir, timeout=30)
            scan = "termux-media-scan exit=" + str(scanned.returncode) + " " + ((scanned.stdout or scanned.stderr or "").strip()[:250])
        return 0, ("Copied and verified OSATURA MP4 into Android shared Movies. "
                   "gallery_path=" + str(destination) + " bytes=" + str(destination.stat().st_size) +
                   " ffprobe=" + (verify.stdout or "").strip().replace("\n", "; ") +
                   " indexing=" + scan)
    if action == "osatura_install_rust":
        if sys.platform != "android" or not shutil.which("pkg"):
            raise AgentError("Rust installation is permitted only through Termux pkg on Android.")
        rustc = shutil.which("rustc")
        cargo = shutil.which("cargo")
        if rustc and cargo:
            return 0, "Rust toolchain already installed: " + subprocess.run([rustc, "--version"], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=12, check=False).stdout.strip() + "; " + subprocess.run([cargo, "--version"], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=12, check=False).stdout.strip()
        free = shutil.disk_usage(Path.home()).free
        if free < 3 * 1024 * 1024 * 1024:
            raise AgentError("Rust install held: less than 3 GiB free storage.")
        pkg = shutil.which("pkg")
        result = run_bounded([pkg, "install", "-y", "rust"], cwd=ROOT, timeout=1800)
        output = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()[-3500:]
        if result.returncode != 0:
            raise AgentError("Termux Rust package installation failed (exit " + str(result.returncode) + "): " + output[-1800:])
        rustc = shutil.which("rustc")
        cargo = shutil.which("cargo")
        if not rustc or not cargo:
            raise AgentError("Termux package command completed but rustc/cargo could not be verified. " + output[-1200:])
        rv = subprocess.run([rustc, "--version"], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=12, check=False).stdout.strip()
        cv = subprocess.run([cargo, "--version"], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=12, check=False).stdout.strip()
        return 0, "Installed and verified Termux Rust toolchain. " + rv + "; " + cv + ". Package output: " + output[-1200:]
    if action == "osatura_device_probe":
        output = [
            "READ-ONLY OSATURA / TERMUX BUILD PROBE",
            "No packages installed, no source cloned, no files changed, and no production work started.",
            "machine=" + os.uname().machine,
            "platform=" + sys.platform,
            "python=" + sys.version.split()[0],
        ]
        for binary, label in (("rustc", "RUSTC"), ("cargo", "CARGO"),
                              ("ffmpeg", "FFMPEG"), ("clang", "CLANG"),
                              ("make", "MAKE"), ("node", "NODE"), ("npm", "NPM"),
                              ("npx", "NPX"), ("chromium", "CHROMIUM"),
                              ("chromium-browser", "CHROMIUM_BROWSER"),
                              ("google-chrome", "GOOGLE_CHROME"), ("blender", "BLENDER")):
            path = shutil.which(binary)
            if not path:
                output.append(label + "=NOT_INSTALLED")
                continue
            try:
                result = run_bounded([path, "--version"], cwd=ROOT, timeout=12)
                first = (result.stdout or result.stderr or "").splitlines()
                output.append(label + "=" + (first[0].strip()[:240] if first else "available")
                              + " exit=" + str(result.returncode))
            except Exception as exc:
                output.append(label + "=ERROR " + type(exc).__name__ + ": " + str(exc)[:160])
        for label, path in (
            ("HOME", Path.home()),
            ("TMP", Path("/data/data/com.termux/files/usr/tmp")),
        ):
            try:
                usage = shutil.disk_usage(path if path.exists() else Path.home())
                output.append(label + "_DISK free_bytes=" + str(usage.free)
                              + " total_bytes=" + str(usage.total))
            except OSError as exc:
                output.append(label + "_DISK unavailable: " + type(exc).__name__)
        try:
            for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
                if line.startswith(("MemTotal:", "MemAvailable:", "SwapTotal:", "SwapFree:")):
                    output.append(line)
        except OSError:
            output.append("MEMINFO unavailable")
        pkg = shutil.which("pkg")
        if pkg:
            try:
                result = run_bounded([pkg, "list-installed"], cwd=ROOT, timeout=25)
                matches = [line.strip() for line in (result.stdout or "").splitlines()
                           if any(word in line.casefold() for word in
                                  ("rust", "cargo", "ffmpeg", "clang", "make", "cmake", "pkg-config"))]
                output.append("RELEVANT_TERMUX_PACKAGES: " + ("; ".join(matches[:30]) or "none"))
            except Exception as exc:
                output.append("PACKAGE_INVENTORY unavailable: " + type(exc).__name__)
        return 0, "\n".join(output)
    if action == "osatura_render_smoke":
        # This isolated test may render a two-second isolated native render clip. Use the
        # Agent's process-group timeout wrapper so a timeout cannot orphan
        # native renderer children on Android.
        process = run_bounded(
            [sys.executable, "tools/osatura_render_smoke.py"],
            cwd=ROOT, timeout=300,
        )
        output = (process.stdout or "") + "\\n" + (process.stderr or "")
        return process.returncode, output[-6500:] or "OSATURA render smoke produced no output."
    if action in {"animation_test", "offline_regression"}:
        return run_remote_offline_tests()
    if action == "an_pipeline_test":
        return run_local_an_pipeline_tests()
    if action == "animation_preview":
        p = subprocess.run([sys.executable, "tools/animation_2d_preview.py"],
                           cwd=ROOT, text=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=600, check=False)
        lines = [line.strip() for line in p.stdout.splitlines() if line.strip()]
        return p.returncode, " | ".join(lines[-10:])[:1800] or "Animation preview produced no output."
    if action == "end_to_end_test":
        return run_e2e_with_heartbeat(req)
    if action == "pipeline_test":
        return run_pipeline_test_with_heartbeat(req)
    if action == "inspect_e2e_report":
        return inspect_e2e_report(req)
    if action == "inspect_job_artifacts":
        return inspect_job_artifacts(req)
    if action == "inspect_source_file":
        return inspect_source_file(req)
    if action == "patch_how_whatif_renderer":
        p = subprocess.run(
            [sys.executable, "tools/patch_how_whatif_renderer.py"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=180, check=False
        )
        return p.returncode, p.stdout[-5000:] or "Minimalist OSATURA renderer patcher produced no output."
    if action == "how_provider_smoke_test":
        engine_root = str(ROOT / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)
        for module_name in (
            "intelligence", "model_router", "engine.model_router",
            "pipeline.how_pipeline"
        ):
            sys.modules.pop(module_name, None)
        import pipeline.how_pipeline as how_pipeline_module
        research = {
            "question": "How does a simple lever make lifting easier?",
            "short_answer": "A lever changes how force is applied by using a pivot.",
            "central_explanation": "A load, effort and fulcrum determine the force and distance trade-off.",
            "known_facts": [
                {"claim": "A lever rotates around a support called a fulcrum.", "source_ids": ["S1"], "confidence": "high"}
            ],
            "interpretations": [
                {"claim": "A longer effort arm can reduce the force needed to lift a load.", "source_ids": ["S1"], "confidence": "high"}
            ],
            "hypotheses": [],
            "uncertainties": ["The exact force depends on the lever geometry and friction."],
            "counterpoints": ["A force advantage requires moving the effort through a greater distance."],
            "surprising_angles": ["Small changes in pivot position can alter the required effort."],
            "mechanism": ["The fulcrum provides a pivot.", "The effort arm creates turning force against the load."],
            "sources": [{"id": "S1", "title": "Synthetic lever mechanics reference", "url": "https://example.org/lever"}],
        }
        smoke_job_id = how_pipeline_module.new_job_id()
        smoke_job_path = how_pipeline_module.folder(smoke_job_id)
        try:
            how_pipeline_module.create_job(
                smoke_job_id, "mythveil_creator",
                "How does a simple lever make lifting easier?", 0
            )
            smoke_job = how_pipeline_module.load_job(smoke_job_id)
            target_seconds = how_pipeline_module.resolve_target_duration(smoke_job)
            minimum_words, maximum_words = how_pipeline_module.narration_word_range(
                target_seconds, smoke_job
            )
            script = how_pipeline_module.write_script(
                research, creator_id="mythveil_creator", job_id=smoke_job_id
            )
            provider = how_pipeline_module._AI_PROVIDER.get()
        finally:
            shutil.rmtree(smoke_job_path, ignore_errors=True)
        if not isinstance(script, dict):
            raise AgentError("Cloud How smoke test returned non-object script: " + type(script).__name__)
        narration = str(script.get("narration", "")).strip()
        actual_words = len(narration.split())
        declared_words = script.get("word_count", 0)
        scenes = script.get("scenes")
        if not minimum_words <= actual_words <= maximum_words:
            raise AgentError(
                "Cloud How smoke narration violates saved job contract: actual_words=" + str(actual_words)
                + " allowed_words=" + str(minimum_words) + "-" + str(maximum_words)
                + " target_seconds=" + str(target_seconds)
                + " declared_word_count=" + str(declared_words)
                + " narration_chars=" + str(len(narration))
                + " scenes=" + str(len(scenes) if isinstance(scenes, list) else "invalid")
                + " provider=" + str((provider or {}).get("provider", "unknown"))
                + " fallback_used=" + str((provider or {}).get("fallback_used", "unknown"))
                + " cloud_attempts=" + str((provider or {}).get("cloud_attempts", "unknown"))
                + "."
            )
        if not isinstance(scenes, list) or not scenes or any(not isinstance(scene, dict) for scene in scenes):
            raise AgentError("Cloud How smoke test returned no valid story scenes: " + str(len(scenes) if isinstance(scenes, list) else "invalid"))
        return 0, (
            "PASS: live cloud-only How script generation and validation. "
            "provider=" + str((provider or {}).get("provider", "unknown")) +
            " fallback_used=" + str((provider or {}).get("fallback_used", "unknown")) +
            " cloud_attempts=" + str((provider or {}).get("cloud_attempts", "unknown")) +
            " words=" + str(actual_words) + " allowed_words=" + str(minimum_words) + "-" + str(maximum_words) + " target_seconds=" + str(target_seconds) +
            " scenes=" + str(len(script["scenes"])) +
            ". No job was created; no local model, renderer, Telegram, upload or publishing was invoked."
        )
    if action == "agnes_adapter_test":
        return run_remote_contract_tests(
            ("tools/agnes_adapter_tests.py",), "Agnes adapter", timeout=180
        )
    if action == "agnes_runtime_check":
        p = subprocess.run(
            [sys.executable, "tools/agnes_runtime_check.py"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=1200, check=False
        )
        lines = [line.strip() for line in p.stdout.splitlines() if line.strip()]
        return p.returncode, " | ".join(lines[-18:])[:3000] or "Agnes runtime diagnostic produced no output."
    if action == "agnes_source_check":
        renderer = ROOT / "engine" / "pipeline" / "agnes_renderer.py"
        routing = ROOT / "engine" / "pipeline" / "workflow_routing.py"
        manual = ROOT / "manuals" / "PROJECT_MASTER_MANUAL.json"
        bot = ROOT / "creator" / "bot.py"
        how = ROOT / "engine" / "pipeline" / "how_pipeline.py"
        whatif = ROOT / "engine" / "pipeline" / "whatif_pipeline.py"
        why = ROOT / "engine" / "pipeline" / "why_pipeline.py"
        files = {p.name: p.read_text(encoding="utf-8") for p in (renderer, routing, bot, how, whatif, why)}
        policy = json.loads(manual.read_text(encoding="utf-8"))
        how_policy = policy.get("terminology", {}).get("how_what_if_renderer")
        print_lines = [
            "RENDERER_SHA256=" + hashlib.sha256(renderer.read_bytes()).hexdigest(),
            "ROUTING_SHA256=" + hashlib.sha256(routing.read_bytes()).hexdigest(),
            "BOT_SHA256=" + hashlib.sha256(bot.read_bytes()).hexdigest(),
            "DEVICE_PROMPT_HAS_CENTER_CROP=" + str("center-cropped to 9:16" in files[renderer.name]).lower(),
            "DEVICE_HAS_AGNES_API_SUBMIT=" + str("/v1/videos" in files[renderer.name] and "def _create_task" in files[renderer.name]).lower(),
            "DEVICE_HAS_AGNES_TASK_POLL=" + str("/agnesapi" in files[renderer.name] and "def _poll_task" in files[renderer.name]).lower(),
            "DEVICE_ROUTING_HAS_AGNES=" + str("AGNES_RENDERER" in files[routing.name]).lower(),
            "HOW_PIPELINE_USES_AGNES=" + str("render_agnes_workflow_clips" in files[how.name]).lower(),
            "HOW_PIPELINE_USES_OSATURA=" + str("osatura_renderer" in files[how.name]).lower(),
            "WHATIF_PIPELINE_USES_AGNES=" + str("render_agnes_workflow_clips" in files[whatif.name]).lower(),
            "WHATIF_PIPELINE_USES_OSATURA=" + str("osatura_renderer" in files[whatif.name]).lower(),
            "WHY_PIPELINE_USES_AGNES=" + str("render_agnes_workflow_clips" in files[why.name]).lower(),
            "MANUAL_HOW_WHATIF_RENDERER=" + str(how_policy),
            "BOT_HAS_HOW_AGNES_HANDLER=" + str("how_agnes_render" in files[bot.name]).lower(),
            "BOT_HAS_HOW_OSATURA_HANDLER=" + str("how_osatura_render" in files[bot.name]).lower(),
            "BOT_OSATURA_QUEUE_NOTICE_COUNT=" + str(files[bot.name].count("Entering the OSATURA video queue")),
        ]
        local_renderer = renderer.read_text(encoding="utf-8")
        remote_renderer = run_git("show", f"origin/{BRANCH}:engine/pipeline/agnes_renderer.py", timeout=45)
        renderer_diff = list(difflib.unified_diff(
            local_renderer.splitlines(), remote_renderer.splitlines(),
            fromfile="device/agnes_renderer.py", tofile="bridge-prep/agnes_renderer.py", n=2
        ))
        print_lines.append("AGNES_RENDERER_DIFF_LINES=" + str(len(renderer_diff)))
        print_lines.append("AGNES_RENDERER_DIFF=" + "\n".join(renderer_diff)[-1300:])
        return 0, " | ".join(print_lines)
    if action == "how_whatif_test":
        return run_remote_contract_tests(
            ("tools/agnes_adapter_tests.py", "tools/how_whatif_contract_tests.py"),
            "How/What If", timeout=360
        )
    if action == "ai_pipeline_test":
        return run_remote_contract_tests(
            ("tools/ai_pipeline_contract_tests.py", "tests/test_pipeline_test_harness.py", "tools/workflow_routing_contract_tests.py", "tools/creator_error_message_tests.py"),
            "AI pipeline and social metadata", timeout=360
        )
    if action == "patch_how_whatif_docs":
        p = subprocess.run(
            [sys.executable, "tools/patch_how_whatif_docs.py"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=180, check=False
        )
        return p.returncode, p.stdout[-5000:] or "How/What If documentation patcher produced no output."
    if action == "patch_how_whatif_creator":
        p = subprocess.run(
            [sys.executable, "tools/patch_how_whatif_creator.py"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=180, check=False
        )
        return p.returncode, p.stdout[-5000:] or "How/What If Creator patcher produced no output."
    if action == "patch_creator_bot":
        p = subprocess.run(
            [sys.executable, "tools/patch_creator_bot.py"],
            cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=180, check=False
        )
        return p.returncode, p.stdout[-5000:] or "Creator Bot patcher produced no output."
    if action == "inspect_creator_integration":
        p = subprocess.run([sys.executable, "tools/inspect_creator_integration.py"],
                           cwd=ROOT, text=True, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=45, check=False)
        # Report storage caps summaries at 6000 characters. Keep the final
        # production-gate summary intact instead of truncating it off the tail.
        return p.returncode, p.stdout[-5800:] or "Creator integration inspection produced no output."
    if action == "inspect_android_candidates":
        return 0, inspect_android_candidates()
    if action == "phonon_cpu_probe":
        return phonon_cpu_probe()
    if action == "audio_diagnostic":
        return audio_diagnostic(req)
    if action == "delete_creator2_failed_script_jobs":
        jobs_root = (ROOT / "engine" / "jobs").resolve()
        if jobs_root.is_symlink() or not jobs_root.is_dir():
            raise AgentError("Engine jobs directory is missing or unsafe.")
        targets = ("mv_20261122_081901_664594", "mv_20261122_082743_676834")
        removed = []
        for job_id in targets:
            folder = jobs_root / job_id
            if folder.is_symlink() or not folder.is_dir():
                raise AgentError("Expected Creator 2 job folder missing or unsafe: " + job_id)
            resolved = folder.resolve(strict=True)
            if resolved.parent != jobs_root:
                raise AgentError("Job folder escaped the jobs root: " + job_id)
            for item in folder.rglob("*"):
                if item.is_symlink():
                    raise AgentError("Symlink found inside target job; refusing deletion: " + job_id)
            manifest_path = folder / "job.json"
            if manifest_path.is_symlink() or not manifest_path.is_file():
                raise AgentError("Job manifest missing or unsafe: " + job_id)
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            if manifest.get("creator_id") != "creator_2":
                raise AgentError("Creator identity mismatch; refusing deletion: " + job_id)
            if manifest.get("replacement_for_incident_id") != "INC-20261118-797AC55A":
                raise AgentError("Incident identity mismatch; refusing deletion: " + job_id)
            stages = manifest.get("stages")
            if not isinstance(stages, dict) or stages.get("script", {}).get("status") != "failed":
                raise AgentError("Script stage is not failed; refusing deletion: " + job_id)
            if any(stages.get(name, {}).get("status") != "waiting" for name in
                   ("images", "audio_captions", "render", "video_review", "private_upload", "public_release")):
                raise AgentError("Downstream work exists; refusing deletion: " + job_id)
            script_path = folder / "script" / "script.json"
            if script_path.exists() or script_path.is_symlink():
                raise AgentError("Script now exists; refusing deletion: " + job_id)
            shutil.rmtree(folder)
            if folder.exists() or folder.is_symlink():
                raise AgentError("Deletion verification failed: " + job_id)
            removed.append(job_id)
        return 0, "Deleted and verified only Creator 2 failed-script job folders: " + ", ".join(removed) + ". No database or other Creator records were changed."
    if action == "inspect_creator_replacement_jobs":
        return 0, inspect_creator_replacement_jobs()
    if action == "jarvis_self_test":
        script = ROOT / "tools" / "jarvis_tests.py"
        if not script.is_file() or script.is_symlink():
            raise AgentError("Jarvis test suite is missing or unsafe.")
        result = run_bounded([sys.executable, str(script)], cwd=ROOT, timeout=180)
        output = ((result.stdout or "") + "\\n" + (result.stderr or "")).strip()
        return result.returncode, output[-5000:]
    if action == "jarvis_cloud_smoke":
        smoke = r"""
import json
import os
import re
import sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / "engine"))
from multibot.jarvis import JarvisCore
core = JarvisCore()
results = []
for provider in ("gemini", "groq"):
    try:
        answer = core.complete(
            "Return a JSON object with status set to MYTHVEIL_JARVIS_PROVIDER_OK",
            provider, queue_timeout=10, timeout=60, max_completion_tokens=512,
        )
        if not isinstance(answer, str) or not answer.strip():
            raise RuntimeError("empty_provider_response")
        results.append({"provider": provider, "status": "passed", "response_chars": len(answer.strip())})
    except Exception as exc:
        code = getattr(exc, "safe_code", None) or getattr(exc, "code", None) or "provider_call_failed"
        code = code if isinstance(code, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", code) else "provider_call_failed"
        message = str(exc)
        message = re.sub(r"(?i)(api[_-]?key|token|secret|password)\\s*[:=]\\s*[^\\s,;]+", r"\\1=[redacted]", message)
        message = re.sub(r"(?i)bearer\\s+[^\\s,;]+", "Bearer [redacted]", message)
        message = re.sub(r"sk-[A-Za-z0-9_-]{12,}", "[redacted]", message)
        message = " ".join(message.split())[:220]
        results.append({"provider": provider, "status": "failed", "error_type": type(exc).__name__, "error_code": code, "detail": message})
print("JARVIS_CLOUD_SMOKE=" + json.dumps(results, sort_keys=True))
sys.exit(0 if all(row["status"] == "passed" for row in results) else 1)
"""
        result = run_bounded([sys.executable, "-c", smoke], cwd=ROOT, timeout=240)
        output = ((result.stdout or "") + "\\n" + (result.stderr or "")).strip()
        return result.returncode, output[-4000:]
    if action == "jarvis_runtime_check":
        import sqlite3 as jarvis_sqlite3
        multibot_root = str(ROOT / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        from multibot import jarvis_operations as jarvis_module
        creators = jarvis_module.discover_creators()
        processes, supervisor_pids = jarvis_module._scan_runtime_processes()
        output = ["READ-ONLY JARVIS PROCESS IDENTITY CHECK",
                  "Supervisor PIDs: " + repr(supervisor_pids)]
        for creator in creators:
            if not creator.get("enabled"):
                continue
            cid = str(creator["creator_id"])
            pids = [item["pid"] for item in processes if item["creator_id"] == cid]
            output.append(cid + ": count=" + str(len(pids)) + " pids=" + repr(pids))
        with jarvis_module.connect() as db:
            rows = db.execute("SELECT event_id,creator_id,phase,status FROM jarvis_events WHERE status!='resolved' ORDER BY created_at DESC LIMIT 12").fetchall()
            output.append("Open Jarvis events: " + repr([dict(row) for row in rows]))
            system_events = db.execute("""
                SELECT e.event_id,e.source_incident_id,e.component,e.phase,e.status,
                       e.summary,e.resolution,l.status AS learning_status,
                       l.verified_resolution,l.verified_at
                FROM jarvis_events e
                LEFT JOIN jarvis_learning_observations l ON l.event_id=e.event_id
                WHERE COALESCE(e.creator_id,'') IN ('','SYSTEM')
                  AND e.phase='engineering_runtime'
                ORDER BY e.created_at DESC LIMIT 12
            """).fetchall()
            output.append("SYSTEM ENGINEERING EVENTS: " +
                          repr([dict(row) for row in system_events]))
            target_event_id = "GDN-20261211-DE4212EC4E"
            target_event = db.execute("""
                SELECT event_id,creator_id,source_incident_id,component,phase,severity,
                       status,summary,diagnostic_json,created_at,updated_at,resolved_at,resolution
                FROM jarvis_events WHERE event_id=?
            """, (target_event_id,)).fetchone()
            if target_event:
                event_data = dict(target_event)
                output.append("TARGET ENGINEERING EVENT: " + repr(event_data))
                learning = db.execute("""
                    SELECT category,exception_type,sanitized_message,status,
                           verified_resolution,first_seen,verified_at
                    FROM jarvis_learning_observations WHERE event_id=?
                """, (target_event_id,)).fetchone()
                output.append("TARGET ENGINEERING LEARNING: " +
                              repr(dict(learning) if learning else None))
                diagnosis = db.execute("""
                    SELECT status,diagnosis_json,updated_at
                    FROM jarvis_ai_diagnoses WHERE event_id=?
                """, (target_event_id,)).fetchone()
                diagnosis_summary = None
                if diagnosis:
                    diagnosis_summary = {"status": diagnosis["status"],
                                          "updated_at": diagnosis["updated_at"]}
                    try:
                        parsed_diagnosis = json.loads(diagnosis["diagnosis_json"] or "{}")
                        evidence_bundle = parsed_diagnosis.get("evidence_bundle")
                        evidence_bundle = evidence_bundle if isinstance(evidence_bundle, dict) else {}
                        files = evidence_bundle.get("files")
                        files = files if isinstance(files, list) else []
                        diagnosis_summary.update({
                            "agreement": parsed_diagnosis.get("agreement"),
                            "consultation_status": parsed_diagnosis.get("consultation_status"),
                            "automatic_repair_authorized": parsed_diagnosis.get("automatic_repair_authorized"),
                            "evidence_scope": evidence_bundle.get("evidence_scope"),
                            "evidence_file_count": len(files),
                            "evidence_files": [
                                {"path": item.get("path"), "parse_status": item.get("parse_status"),
                                 "sha256": item.get("sha256")}
                                for item in files[:8] if isinstance(item, dict)
                            ],
                        })
                    except (TypeError, ValueError):
                        diagnosis_summary["details"] = "invalid_or_unavailable"
                output.append("TARGET ENGINEERING AI DIAGNOSIS: " + repr(diagnosis_summary))
                source_ref = event_data.get("source_incident_id")
                if source_ref and not str(source_ref).startswith("jarvis-change:"):
                    support = db.execute("""
                        SELECT incident_id,creator_id,job_id,phase,source,summary,
                               error_type,error_detail,status,created_at,resolved_at,resolved_by
                        FROM support_incidents WHERE incident_id=?
                    """, (source_ref,)).fetchone()
                    output.append("TARGET ENGINEERING SUPPORT INCIDENT: " +
                                  repr(dict(support) if support else None))
                audit = db.execute("""
                    SELECT actor,action,target_id,details_json,created_at
                    FROM jarvis_audit
                    WHERE target_id=? OR target_id=?
                    ORDER BY created_at DESC LIMIT 12
                """, (target_event_id, source_ref or "")).fetchall()
                output.append("TARGET ENGINEERING AUDIT: " + repr([dict(row) for row in audit]))
                # Jarvis stores bounded pre-deployment evidence separately from Jarvis.
                # Read only the exact change ledger and manifests; never expose the patch body.
                jarvis_root = Path.home() / ".cache" / "mythveil-jarvis"
                jarvis_db_path = jarvis_root / "experience.sqlite3"
                if jarvis_db_path.is_file() and not jarvis_db_path.is_symlink():
                    try:
                        with jarvis_sqlite3.connect(
                            "file:" + str(jarvis_db_path) + "?mode=ro", uri=True, timeout=8
                        ) as jarvis_db:
                            jarvis_db.row_factory = jarvis_sqlite3.Row
                            tables = {row[0] for row in jarvis_db.execute(
                                "SELECT name FROM sqlite_master WHERE type='table'"
                            )}
                            if "change_outcomes" in tables:
                                outcome = jarvis_db.execute("""
                                    SELECT change_id,diff_sha256,tests_passed,review_passed,
                                           postconditions_passed,verified,recorded_at,
                                           postcondition_evidence_sha256
                                    FROM change_outcomes WHERE change_id='change_0070'
                                """).fetchone()
                                output.append("JARVIS CHANGE_0070 OUTCOME: " +
                                              repr(dict(outcome) if outcome else None))
                            if "change_evidence" in tables:
                                evidence = jarvis_db.execute("""
                                    SELECT change_id,diff_sha256,dependency_paths_json,
                                           test_profiles_json,tests_passed,reviewer_provider,
                                           review_verdict,review_confidence,findings_json,
                                           review_passed,recorded_at,implementer_provider
                                    FROM change_evidence WHERE change_id='change_0070'
                                """).fetchone()
                                output.append("JARVIS CHANGE_0070 EVIDENCE: " +
                                              repr(dict(evidence) if evidence else None))
                    except (sqlite3.Error, OSError) as exc:
                        output.append("JARVIS CHANGE_0070 LEDGER READ ERROR: " +
                                      type(exc).__name__)
                else:
                    output.append("JARVIS CHANGE_0070 LEDGER: missing_or_unsafe")
                for label, relative in (
                    ("STAGED RELEASE", "staged_releases/change_0070/manifest.json"),
                    ("ROLLBACK PLAN", "rollback/change_0070/manifest.json"),
                ):
                    manifest_path = jarvis_root / relative
                    if manifest_path.is_file() and not manifest_path.is_symlink():
                        try:
                            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                            output.append("JARVIS CHANGE_0070 " + label + ": " +
                                          repr(manifest)[:2200])
                        except (OSError, ValueError):
                            output.append("JARVIS CHANGE_0070 " + label + ": invalid_or_unreadable")
                    else:
                        output.append("JARVIS CHANGE_0070 " + label + ": absent")
            alerts = db.execute("SELECT event_id,status,attempts,retry_after,last_error FROM jarvis_alerts ORDER BY alert_id DESC LIMIT 12").fetchall()
            output.append("Recent Jarvis alert states: " + repr([dict(row) for row in alerts]))
            incident_id = "INC-20261122-E7CF7272"
            incident = db.execute(
                "SELECT incident_id,creator_id,job_id,phase,source,summary,error_type,"
                "error_detail,status,created_at,resolved_at,resolved_by,owner_resumed_at "
                "FROM support_incidents WHERE incident_id=?",
                (incident_id,),
            ).fetchone()
            if incident:
                incident_data = dict(incident)
                output.append("TARGET SUPPORT INCIDENT: " + repr(incident_data))
                cid = incident_data.get("creator_id")
                if cid:
                    open_incidents = db.execute(
                        "SELECT incident_id,job_id,phase,source,summary,status,created_at "
                        "FROM support_incidents WHERE creator_id=? AND status='open' "
                        "ORDER BY created_at",
                        (cid,),
                    ).fetchall()
                    output.append("ALL OPEN INCIDENTS FOR TARGET CREATOR: " +
                                  repr([dict(row) for row in open_incidents]))
                    quota_table = db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' "
                        "AND name='standalone_quota_usage'"
                    ).fetchone()
                    if quota_table:
                        reservations = db.execute(
                            "SELECT job_id,status,work_phase,work_active,work_heartbeat,updated_at "
                            "FROM standalone_quota_usage WHERE creator_id=? "
                            "ORDER BY updated_at DESC LIMIT 20",
                            (cid,),
                        ).fetchall()
                        quota_rows = []
                        for reservation in reservations:
                            item = dict(reservation)
                            state, root_label = locate_job_artifact(
                                item.get("job_id"), ROOT / "engine"
                            )
                            item["job_path_state"] = state
                            item["job_path_root"] = root_label
                            quota_rows.append(item)
                        output.append("TARGET CREATOR QUOTA RESERVATIONS: " + repr(quota_rows))
                    runtime = db.execute(
                        "SELECT bot_key,enabled,last_seen,last_start,last_exit,last_error "
                        "FROM bot_runtime WHERE bot_key=?",
                        ("creator:" + str(cid),),
                    ).fetchone()
                    output.append("TARGET CREATOR RUNTIME ROW: " +
                                  repr(dict(runtime) if runtime else None))
            else:
                output.append("TARGET SUPPORT INCIDENT NOT FOUND: " + incident_id)
            ai_table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='jarvis_ai_diagnoses'"
            ).fetchone()
            if ai_table:
                diagnoses = db.execute(
                    "SELECT event_id,status,diagnosis_json,updated_at FROM jarvis_ai_diagnoses "
                    "ORDER BY updated_at DESC LIMIT 10"
                ).fetchall()
                compact = []
                for item in diagnoses:
                    try:
                        payload = json.loads(item["diagnosis_json"] or "{}")
                    except (TypeError, ValueError):
                        payload = {}
                    providers = payload.get("providers", {}) if isinstance(payload, dict) else {}
                    compact.append({
                        "event_id": item["event_id"],
                        "status": item["status"],
                        "agreement": payload.get("agreement"),
                        "gemini": (providers.get("gemini") or {}).get("status"),
                        "groq": (providers.get("groq") or {}).get("status"),
                        "updated_at": item["updated_at"],
                    })
                output.append("Recent Jarvis AI diagnoses: " + repr(compact))
            else:
                output.append("Jarvis AI diagnosis table: not initialized.")
        state = load_state()
        current_fingerprint = admin_code_fingerprint()
        recorded_fingerprint = state.get("admin_code_fingerprint")
        output.append("Admin source fingerprint matches verified reload: " +
                      str(recorded_fingerprint == current_fingerprint))
        output.append("Admin reload pending: " +
                      str(bool(state.get("admin_reload_pending"))))
        output.append("Admin last verified reload timestamp: " +
                      repr(state.get("admin_last_reload_at")))
        sv = admin_service_command()
        if sv:
            running, admin_pid, detail = admin_service_status(sv)
            output.append("Admin service: " + detail +
                          " | running=" + str(running) +
                          " | pid=" + repr(admin_pid))
        else:
            output.append("Admin service status unavailable: sv command missing")
        output.append("READ ONLY: no process, incident, alert or permission was changed.")
        return 0, "\n".join(output)
    if action in {"pause_creator", "resume_creator"}:
        cid = req["creator_id"]
        db_path = ROOT / "multibot" / "control.db"
        if db_path.is_symlink() or not db_path.is_file():
            raise AgentError("Control database is missing or unsafe.")
        with jarvis_sqlite3.connect(str(db_path), timeout=10) as db:
            db.row_factory = jarvis_sqlite3.Row
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT enabled,access_policy,production_authorized FROM creators WHERE creator_id=?",
                (cid,),
            ).fetchone()
            if not row:
                raise AgentError("Creator is not registered.")
            if action == "pause_creator":
                active = db.execute(
                    "SELECT job_id,work_phase,work_heartbeat FROM standalone_quota_usage "
                    "WHERE creator_id=? AND work_active=1 ORDER BY updated_at",
                    (cid,),
                ).fetchall()
                open_incidents = db.execute(
                    "SELECT COUNT(*) FROM support_incidents WHERE creator_id=? AND status='open'",
                    (cid,),
                ).fetchone()[0]
                if not open_incidents:
                    raise AgentError("No open support incident exists; refusing to apply an incident pause.")
                event = "creator_production_paused_for_incident"
                details = (
                    cid + "; open_incidents=" + str(open_incidents)
                    + "; active_work=" + str(len(active))
                )
                message = (
                    "CREATOR PRODUCTION PAUSED: " + cid
                    + "; open_incidents=" + str(open_incidents)
                    + "; active_work_preserved=" + str(len(active))
                    + ". Telegram bot lifecycle is unchanged and remains online for /start, /help, /status and /support. "
                    "The Creator incident guard blocks new production actions until all incidents are resolved. "
                    "Admin ON/OFF state, quotas, approvals and job files are unchanged."
                )
            else:
                pending_delete = db.execute(
                    "SELECT 1 FROM creator_deletion_requests WHERE creator_id=? "
                    "AND status IN ('pending','draining','blocked') LIMIT 1",
                    (cid,),
                ).fetchone()
                if pending_delete:
                    raise AgentError("A Creator deletion request is pending; refusing to clear the incident pause.")
                open_incidents = db.execute(
                    "SELECT COUNT(*) FROM support_incidents WHERE creator_id=? AND status='open'",
                    (cid,),
                ).fetchone()[0]
                if open_incidents:
                    raise AgentError("Open support incidents remain; refusing to clear the production pause.")
                event = "creator_production_pause_cleared"
                details = cid
                message = (
                    "CREATOR PRODUCTION PAUSE CLEARED: " + cid
                    + ". The Admin ON/OFF lifecycle setting was not changed; a Creator that Admin intentionally turned OFF stays OFF. "
                    "Production is available only if the Creator is already ON, Admin policy permits it, and other gates pass."
                )
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='audit'"
            ).fetchone():
                db.execute(
                    "INSERT INTO audit(actor,event,details,created_at) VALUES(?,?,?,?)",
                    ("phone-agent-owner", event, details, int(time.time())),
                )
            db.commit()
        return 0, message
    if action == "inspect_runtime":
        return 0, inspect_runtime()
    if action == "inspect_why_idea_failure":
        return 0, inspect_why_idea_failure()
    if action == "admin_telegram_health_check":
        return 0, admin_telegram_health_check()
    if action == "admin_post_restart_audit":
        return 0, admin_post_restart_audit()
    if action == "restart_admin_supervised":
        service = "mythveil-admin"
        prefix = Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr"))
        service_dir = prefix / "var" / "service" / service
        sv = shutil.which("sv")
        runsv = shutil.which("runsv")
        run_file = service_dir / "run"
        if not sv or not runsv or not service_dir.is_dir() or run_file.is_symlink() or not run_file.is_file():
            raise AgentError("Admin supervised service definition is missing or unsafe.")
        def read_cmdline(pid):
            try:
                return (Path("/proc") / str(pid) / "cmdline").read_bytes().replace(bytes([0]), b" ").decode("utf-8", "replace")
            except OSError:
                return ""
        def parent_pid(pid):
            try:
                status_text = (Path("/proc") / str(pid) / "status").read_text(encoding="utf-8")
                match = re.search(r"(?m)^PPid:\s*(\d+)$", status_text)
                return int(match.group(1)) if match else None
            except (OSError, ValueError):
                return None
        def admin_pids():
            found = []
            for entry in Path("/proc").iterdir():
                if not entry.name.isdigit():
                    continue
                pid = int(entry.name)
                cmd = read_cmdline(pid)
                if "admin_bot.py" not in cmd or "runit_adopt.py admin" in cmd:
                    continue
                adopter_pid = parent_pid(pid)
                if adopter_pid is None:
                    continue
                adopter_cmd = read_cmdline(adopter_pid)
                if "runit_adopt.py admin" not in adopter_cmd:
                    continue
                found.append(pid)
            return sorted(set(found))
        before = admin_pids()
        if len(before) != 1:
            raise AgentError("Refusing Admin restart: expected exactly one supervised Admin process, found " + repr(before))
        service_status = subprocess.run([sv, "status", service], text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        timeout=8, check=False).stdout.strip()
        if not service_status.startswith("run:"):
            raise AgentError("Refusing Admin restart: supervised service is not running: " + service_status)
        result = subprocess.run([sv, "restart", service], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                timeout=75, check=False)
        if result.returncode:
            raise AgentError("Admin restart command failed: " + (result.stdout or "")[:500])
        deadline = time.time() + 45
        after = []
        status = ""
        while time.time() < deadline:
            status_result = subprocess.run([sv, "status", service], text=True,
                                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                           timeout=8, check=False)
            status = status_result.stdout.strip()
            after = admin_pids()
            if status.startswith("run:") and len(after) == 1 and after[0] not in before:
                break
            time.sleep(1)
        if not status.startswith("run:") or len(after) != 1 or after[0] in before:
            raise AgentError("Admin restart could not be independently verified. status="
                             + status + "; before=" + repr(before) + "; after=" + repr(after))
        return 0, ("Admin restarted under its existing runsv supervisor. Before PID="
                  + repr(before) + "; after PID=" + repr(after)
                  + "; service=" + status + ".")
    if action == "reconcile_stale_runtime_activity":
        db_path = ROOT / "multibot" / "control.db"
        cutoff = time.time() - 1800
        with sqlite3.connect(str(db_path), timeout=10) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT creator_id,status,work_active,work_phase,work_heartbeat FROM standalone_quota_usage WHERE job_id=?", (req["job_id"],)).fetchone()
            if not row or row["creator_id"] != req["creator_id"] or row["status"] != "cancelled" or not row["work_active"] or row["work_phase"] != "standard_script_recovery":
                raise AgentError("Runtime lease identity/state mismatch; no database changes made.")
            heartbeat = row["work_heartbeat"]
            if heartbeat is None or heartbeat >= cutoff:
                raise AgentError("Runtime lease heartbeat is not older than the 30-minute stale threshold; preserving it.")
            cur = db.execute("UPDATE standalone_quota_usage SET work_active=0,work_phase=NULL,work_heartbeat=NULL,updated_at=? WHERE job_id=? AND creator_id=? AND status='cancelled' AND work_active=1 AND work_phase='standard_script_recovery' AND work_heartbeat=? AND work_heartbeat<?", (time.time(), req["job_id"], req["creator_id"], heartbeat, cutoff))
            if cur.rowcount != 1:
                raise AgentError("Runtime lease changed during reconciliation; no further action taken.")
            db.commit()
        return 0, "STALE RUNTIME ACTIVITY LEASE RELEASED; no job folder, generated work, or Creator process was deleted: " + req["job_id"]
    if action == "reconcile_stale_reservation":
        multibot_root = str(ROOT / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        import bridge as quota_bridge
        moved = quota_bridge.reconcile_stale_standalone_job(
            req["job_id"], req["creator_id"]
        )
        return 0, "STALE JOB MOVED TO RECOVERABLE TRASH: " + str(moved)
    if action == "apply_changes":
        summary = apply_changes(req["changes"], req.get("conflict_policy", "merge"))
        return (2 if "Preserved local user edits" in summary or summary.startswith("Blocked safely:") else 0), summary
    if action == "rollback_change":
        return rollback_change(req["change_id"])
    if action == "self_test":
        assert safe_path("tools/mythveil_agent.py").name == "mythveil_agent.py"
        assert safe_path("creator/inbox/trends_engine.py").name == "trends_engine.py"
        assert safe_path(".github/workflows/offline-validation.yml").name == "offline-validation.yml"
        for control_path in ("tools/requests/next.json", "tools/reports/latest.json"):
            try:
                safe_path(control_path)
            except AgentError:
                pass
            else:
                raise AgentError("Self-test failed: control-plane path was writable")
        for bad in ("../../etc/passwd", "secrets/token.json", "engine/jobs/item.json"):
            try:
                safe_path(bad)
            except AgentError:
                pass
            else:
                raise AgentError("Self-test failed: unsafe path was accepted")
        validate_text("tools/sample.py", "value = 1\n")
        validate_text("tools/sample.json", '{"ok": true}')
        verify_process_group_timeout_cleanup()
        for rel, body in (("tools/sample.py", "def broken(:\n"),
                          ("tools/sample.json", "{broken")):
            try:
                validate_text(rel, body)
            except (SyntaxError, json.JSONDecodeError):
                pass
            else:
                raise AgentError("Self-test failed: invalid source was accepted")
        rotation_test = subprocess.run([sys.executable, "tools/service_rotation_tests.py"], cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30, check=False)
        if rotation_test.returncode != 0:
            raise AgentError("Service rotation contract tests failed: " + (rotation_test.stdout or "")[-1200:])
        return 0, "PASS: allowlist, traversal/sensitive-path rejection, Python/JSON parsing, process-group cleanup, and four-hour graceful rotation. " + (rotation_test.stdout or "").strip()
    raise AgentError("Unsupported action")
def _stage_terminal_queue_archive(request_id: str, parent: str, git_isolated) -> bool:
    """Move a reported terminal request out of the active queue in the same report commit."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", request_id):
        raise AgentError("Invalid request ID for queue archival")
    source_path = REQUEST_QUEUE + "/" + request_id + ".json"
    archive_path = "tools/requests/archive/" + request_id + ".json"
    try:
        source_blob = git_isolated("rev-parse", parent + ":" + source_path)
    except AgentError as exc:
        detail = str(exc).casefold()
        if any(term in detail for term in ("does not exist", "needed a single revision", "unknown revision")):
            return False
        raise
    try:
        archive_blob = git_isolated("rev-parse", "--verify", parent + ":" + archive_path)
    except AgentError as exc:
        detail = str(exc).casefold()
        if any(term in detail for term in ("does not exist", "needed a single revision", "unknown revision")):
            archive_blob = None
        else:
            raise
    if archive_blob and archive_blob != source_blob:
        conflict_path = (
            "tools/requests/conflicts/" + request_id + "-"
            + source_blob[:12] + ".json"
        )
        try:
            conflict_blob = git_isolated("rev-parse", "--verify", parent + ":" + conflict_path)
        except AgentError as exc:
            detail = str(exc).casefold()
            if any(term in detail for term in ("does not exist", "needed a single revision", "unknown revision")):
                conflict_blob = None
            else:
                raise
        if conflict_blob and conflict_blob != source_blob:
            raise AgentError("Queue conflict quarantine path contains different content for " + request_id)
        if not conflict_blob:
            git_isolated("update-index", "--add", "--cacheinfo",
                         "100644," + source_blob + "," + conflict_path)
    elif not archive_blob:
        git_isolated("update-index", "--add", "--cacheinfo",
                     "100644," + source_blob + "," + archive_path)
    git_isolated("update-index", "--force-remove", source_path)
    return True


def _publish_report_serial(req: dict, code: int, summary: str, status: str | None = None) -> None:
    report = {
        "schema_version": 1, "request_id": req["request_id"],
        "action": req["action"],
        "status": status or ("passed" if code == 0 else ("blocked" if code == 2 else "failed")),
        "exit_code": int(code), "summary": summary,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "local_commit": run_git("rev-parse", "--short", "HEAD"),
    }
    body = (json.dumps(report, indent=2, sort_keys=True) + "\n").encode("utf-8")
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    index_path = STATE_DIR / ("report-index-" + str(os.getpid()) + "-" + str(uuid.uuid4().hex))
    env = os.environ.copy()
    env["GIT_INDEX_FILE"] = str(index_path)
    def git_isolated(*args: str, input_bytes: bytes | None = None) -> str:
        p = subprocess.run(["git", *args], cwd=ROOT, env=env, input=input_bytes,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if p.returncode:
            raise AgentError((p.stderr or p.stdout).decode("utf-8", "replace")[:1200])
        return p.stdout.decode("utf-8", "replace").strip()
    try:
        blob = git_isolated("hash-object", "-w", "--stdin", input_bytes=body)
        request_report = REQUEST_REPORTS + "/" + req["request_id"] + ".json"
        for attempt in range(4):
            fetch_branch()
            parent = run_git("rev-parse", f"origin/{BRANCH}")
            git_isolated("read-tree", parent)
            git_isolated("update-index", "--add", "--cacheinfo",
                         "100644," + blob + "," + REPORT)
            git_isolated("update-index", "--add", "--cacheinfo",
                         "100644," + blob + "," + request_report)
            if report["status"] in {"passed", "failed", "blocked", "report_storage_failed", "invalid_manifest"}:
                _stage_terminal_queue_archive(req["request_id"], parent, git_isolated)
            tree = git_isolated("write-tree")
            commit = git_isolated("commit-tree", tree, "-p", parent,
                                  "-m", "Bridge result " + req["request_id"])
            push = run_bounded(
                ["git", "push", "origin", commit + ":refs/heads/" + BRANCH],
                cwd=ROOT, env=push_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=180,
            )
            if push.returncode == 0:
                return
            if attempt == 3 or not any(term in push.stdout.lower()
                                       for term in ("non-fast-forward", "fetch first", "rejected")):
                raise AgentError(push.stdout.strip()[:1200] or "Report push failed")
        raise AgentError("Report push could not converge after four safe attempts")
    finally:
        try:
            index_path.unlink()
        except FileNotFoundError:
            pass
def publish_report(req: dict, code: int, summary: str, status: str | None = None) -> None:
    with _REPORT_LOCK:
        _publish_report_serial(req, code, summary, status)

def persist_pending_report(req: dict, code: int, summary: str) -> Path:
    request_id = req.get("request_id")
    if not isinstance(request_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", request_id):
        raise AgentError("Cannot persist report with invalid request ID")
    folder = STATE_DIR / "pending-reports"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / (request_id + ".json")
    payload = {"schema_version": 1, "request": req, "exit_code": int(code),
               "summary": str(summary)[:6000],
               "status": "passed" if code == 0 else ("blocked" if code == 2 else "failed")}
    temp = target.with_name(target.name + "." + uuid.uuid4().hex + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True), encoding="utf-8")
    os.chmod(temp, 0o600)
    os.replace(temp, target)
    return target

def deliver_pending_report(path: Path) -> None:
    payload = json.loads(path.read_text(encoding="utf-8"))
    req = payload.get("request")
    if not isinstance(req, dict) or req.get("request_id") != path.stem:
        raise AgentError("Pending report identity mismatch")
    code = payload.get("exit_code")
    if not isinstance(code, int) or isinstance(code, bool) or code not in {0, 1, 2}:
        raise AgentError("Pending report exit code is invalid")
    summary = payload.get("summary")
    if not isinstance(summary, str):
        raise AgentError("Pending report summary is invalid")
    publish_report(req, code, summary)
    update_request_state(path.stem, payload["status"], summary)
    path.unlink()

def retry_pending_reports(limit: int = 30) -> None:
    folder = STATE_DIR / "pending-reports"
    if not folder.is_dir():
        return
    paths = sorted(folder.glob("*.json"))[:limit]
    for path in paths:
        try:
            deliver_pending_report(path)
            print("Delivered pending request report:", path.stem, flush=True)
        except Exception as exc:
            detail = type(exc).__name__ + ": " + str(exc)[:220]
            try:
                update_request_state(path.stem, "report_pending", detail)
            except Exception as state_exc:
                print("REPORT STATE UPDATE DEFERRED:", path.stem,
                      type(state_exc).__name__, str(state_exc)[:180], flush=True)
            print("REPORT DELIVERY RETRY:", path.stem, type(exc).__name__,
                  str(exc)[:240], flush=True)
def publish_agent_health(status: str, detail: str = "") -> None:
    if status not in {"polling", "healthy", "degraded", "draining", "sleeping"}:
        raise AgentError("Invalid agent health status")
    state = load_state()
    now = time.time()
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    local_health = {"schema_version": 1, "agent_build": AGENT_BUILD,
                    "pid": os.getpid(), "status": status,
                    "checked_at_epoch": now,
                    "checked_at": datetime.now(timezone.utc).isoformat(),
                    "last_request_id": state.get("last_request_id")}
    heartbeat_path = STATE_DIR / "agent-heartbeat.json"
    heartbeat_tmp = heartbeat_path.with_suffix(".tmp")
    heartbeat_tmp.write_text(json.dumps(local_health, sort_keys=True), encoding="utf-8")
    os.chmod(heartbeat_tmp, 0o600)
    os.replace(heartbeat_tmp, heartbeat_path)
    if now - float(state.get("last_health_publish_at", 0) or 0) < 60:
        return
    if (not ROOT.is_dir()
            or run_git("rev-parse", "--show-toplevel") != str(ROOT)
            or run_git("branch", "--show-current") != BRANCH
            or run_git("remote", "get-url", "origin") != REMOTE):
        raise AgentError("Agent health publisher repository identity check failed")
    health = {
        "schema_version": 1,
        "agent_build": AGENT_BUILD,
        "status": status,
        "pid": os.getpid(),
        "hostname": socket.gethostname()[:80],
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "last_request_id": state.get("last_request_id"),
        "last_status": state.get("last_status"),
        "detail": str(detail)[:500],
    }
    body = (json.dumps(health, indent=2, sort_keys=True) + "\n").encode("utf-8")
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    index_path = STATE_DIR / ("health-index-" + str(os.getpid()) + "-" + str(uuid.uuid4().hex))
    env = os.environ.copy()
    env["GIT_INDEX_FILE"] = str(index_path)
    def git_isolated(*args: str, input_bytes: bytes | None = None) -> str:
        p = subprocess.run(["git", *args], cwd=ROOT, env=env, input=input_bytes,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)
        if p.returncode:
            raise AgentError((p.stderr or p.stdout).decode("utf-8", "replace")[:1000])
        return p.stdout.decode("utf-8", "replace").strip()
    try:
        blob = git_isolated("hash-object", "-w", "--stdin", input_bytes=body)
        for attempt in range(4):
            fetch = run_bounded(
                ["git", "fetch", "--no-tags", "--filter=blob:none", "origin", HEALTH_BRANCH],
                cwd=ROOT, env=ssh_env(443), timeout=30,
            )
            if fetch.returncode:
                raise AgentError((fetch.stderr or fetch.stdout).strip()[:1000]
                                 or "Could not fetch the dedicated agent-health branch")
            parent = run_git("rev-parse", f"origin/{HEALTH_BRANCH}")
            git_isolated("read-tree", parent)
            git_isolated("update-index", "--add", "--cacheinfo",
                         "100644," + blob + ",tools/reports/agent-health.json")
            tree = git_isolated("write-tree")
            commit = git_isolated("commit-tree", tree, "-p", parent,
                                  "-m", "Agent heartbeat " + AGENT_BUILD)
            push = run_bounded(
                ["git", "push", "origin", commit + ":refs/heads/" + HEALTH_BRANCH],
                cwd=ROOT, env=push_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=90,
            )
            if push.returncode == 0:
                state["last_health_publish_at"] = now
                save_state(state)
                return
            if attempt == 3 or not any(term in push.stdout.lower()
                                       for term in ("non-fast-forward", "fetch first", "rejected")):
                raise AgentError(push.stdout.strip()[:1000] or "Agent heartbeat push failed")
        raise AgentError("Agent heartbeat push could not converge")
    finally:
        try:
            index_path.unlink()
        except FileNotFoundError:
            pass
def run_e2e_with_heartbeat(req: dict) -> tuple[int, str]:
    if req.get("owner_authorized") is not True:
        raise AgentError("End-to-end test requires explicit owner authorization.")
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    log_path = STATE_DIR / ("e2e-" + str(os.getpid()) + ".log")
    started = time.monotonic()
    stop = threading.Event()
    heartbeat_errors: list[str] = []
    try:
        publish_report(req, 0, "RUNNING: end-to-end test accepted; preparing runner.", "running")
    except Exception as exc:
        heartbeat_errors.append("start report: " + type(exc).__name__ + ": " + str(exc)[:180])
    def heartbeat() -> None:
        while not stop.wait(60):
            elapsed = int(time.monotonic() - started)
            try:
                tail = ""
                try:
                    tail = log_path.read_text(encoding="utf-8", errors="replace")[-1800:]
                except OSError:
                    pass
                summary = "RUNNING: E2E active for " + str(elapsed) + "s."
                if tail.strip():
                    summary += " Latest runner output: " + tail.strip()[-1800:]
                publish_report(req, 0, summary, "running")
            except Exception as exc:
                heartbeat_errors.append(type(exc).__name__ + ": " + str(exc)[:180])
                print("E2E heartbeat report failed:", heartbeat_errors[-1], flush=True)
    thread = threading.Thread(target=heartbeat, name="mythveil-e2e-heartbeat", daemon=True)
    thread.start()
    process = None
    try:
        with log_path.open("w", encoding="utf-8") as output:
            process = subprocess.Popen(
                [sys.executable, "tools/run_end_to_end_test.py"],
                cwd=ROOT, text=True, stdout=output, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            try:
                return_code = process.wait(timeout=2700)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
                return_code = 124
                with log_path.open("a", encoding="utf-8") as stream:
                    stream.write("\\nAGENT: E2E exceeded six-hour safety limit; process group terminated.\\n")
    finally:
        stop.set()
        thread.join(timeout=5)
    try:
        output = log_path.read_text(encoding="utf-8", errors="replace")[-6500:]
    except OSError:
        output = "E2E log could not be read."
    if heartbeat_errors:
        output += "\nHeartbeat/report warnings: " + " | ".join(heartbeat_errors[-3:])
    return return_code, output or "End-to-end test produced no output."
def run_pipeline_test_with_heartbeat(req: dict) -> tuple[int, str]:
    """Run a disposable component/full-pipeline test without touching Creator workers."""
    if req.get("owner_authorized") is not True:
        raise AgentError("Pipeline test requires explicit owner authorization.")
    mode, stage = req["mode"], req["stage"]
    command = [sys.executable, "tools/run_end_to_end_test.py", "--pipeline-test", "--mode", mode, "--stage", stage]
    if req.get("gallery") is True:
        command.append("--gallery")
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    log_path = STATE_DIR / ("pipeline-test-" + str(os.getpid()) + ".log")
    started = time.monotonic()
    stop = threading.Event()
    heartbeat_errors: list[str] = []
    try:
        publish_report(req, 0, "RUNNING: isolated " + mode + " " + stage + " test accepted.", "running")
    except Exception as exc:
        heartbeat_errors.append("start report: " + type(exc).__name__ + ": " + str(exc)[:180])
    def heartbeat() -> None:
        while not stop.wait(60):
            elapsed = int(time.monotonic() - started)
            try:
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-1600:] if log_path.exists() else ""
                summary = "RUNNING: isolated pipeline test active for " + str(elapsed) + "s."
                if tail.strip():
                    summary += " Latest test output: " + tail.strip()[-1600:]
                publish_report(req, 0, summary, "running")
            except Exception as exc:
                heartbeat_errors.append(type(exc).__name__ + ": " + str(exc)[:180])
                print("Pipeline-test heartbeat report failed:", heartbeat_errors[-1], flush=True)
    thread = threading.Thread(target=heartbeat, name="mythveil-pipeline-test-heartbeat", daemon=True)
    thread.start()
    process = None
    try:
        with log_path.open("w", encoding="utf-8") as output:
            process = subprocess.Popen(command, cwd=ROOT, text=True, stdout=output, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
            try:
                return_code = process.wait(timeout=2700)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
                return_code = 124
                with log_path.open("a", encoding="utf-8") as stream:
                    stream.write("\nAGENT: isolated pipeline test exceeded 45-minute safety limit.\n")
    finally:
        stop.set()
        thread.join(timeout=5)
    try:
        output = log_path.read_text(encoding="utf-8", errors="replace")[-6500:]
    except OSError:
        output = "Pipeline test log could not be read."
    if heartbeat_errors:
        output += "\\nHeartbeat/report warnings: " + " | ".join(heartbeat_errors[-3:])
    status = "passed" if return_code == 0 else "failed"
    try:
        publish_report(req, return_code, "COMPLETED: isolated " + mode + " " + stage + " test " + status + ".\n" + output[-1400:], status)
    except Exception as exc:
        output += "\nFinal report warning: " + type(exc).__name__ + ": " + str(exc)[:180]
    return return_code, output or "Isolated pipeline test produced no output."
def worktree_blockers() -> list[str]:
    blockers = []
    if subprocess.run(["git", "diff", "--quiet"], cwd=ROOT).returncode:
        blockers.append("tracked unstaged changes")
    if subprocess.run(["git", "diff", "--cached", "--quiet"], cwd=ROOT).returncode:
        blockers.append("staged changes")
    return blockers
def sync_jarvis_repair_book() -> None:
    outbox = ROOT / "multibot" / ".repair_book_outbox.json"
    target = "multibot/repair_book.json"
    if not outbox.is_file():
        return
    raw = outbox.read_bytes()
    if not raw or len(raw) > 64 * 1024:
        raise AgentError("Jarvis repair-book outbox is empty or exceeds 64 KiB.")
    incoming = json.loads(raw.decode("utf-8"))
    if (not isinstance(incoming, dict) or incoming.get("schema_version") != 1
            or not isinstance(incoming.get("guides"), list)
            or len(incoming["guides"]) > 200
            or not isinstance(incoming.get("manual_recoveries", []), list)
            or len(incoming.get("manual_recoveries", [])) > 200):
        raise AgentError("Jarvis repair-book outbox schema is invalid.")
    required = {"guide_id", "problem_signature", "title", "playbook_id",
                "approved_by", "approved_at", "verified_successes",
                "auto_after_occurrences", "status", "procedure", "verification"}
    recovery_required = {"record_id", "incident_id", "event_id", "creator_id",
                         "phase", "source", "summary", "error_type", "job_id",
                         "diagnostic", "verified_at", "verification_result",
                         "root_cause", "repair_action", "status", "executable"}
    for recovery in incoming.get("manual_recoveries", []):
        if (not isinstance(recovery, dict) or set(recovery) != recovery_required
                or not re.fullmatch(r"[0-9a-f]{20}", str(recovery["record_id"]))
                or not re.fullmatch(r"[A-Za-z0-9_-]{8,100}", str(recovery["incident_id"]))
                or not re.fullmatch(r"[A-Za-z0-9_-]{8,100}", str(recovery["event_id"]))
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", str(recovery["creator_id"]))
                or recovery["status"] != "verified_manual_resolution_pending_repair_details"
                or recovery["executable"] is not False
                or not isinstance(recovery["diagnostic"], dict)
                or not isinstance(recovery["verified_at"], int)
                or len(json.dumps(recovery, ensure_ascii=False).encode("utf-8")) > 6000):
            raise AgentError("Jarvis manual-recovery record failed strict validation.")
    for guide in incoming["guides"]:
        if (not isinstance(guide, dict) or set(guide) != required
                or not re.fullmatch(r"[0-9a-f]{20}", str(guide["guide_id"]))
                or not re.fullmatch(r"[0-9a-f]{64}", str(guide["problem_signature"]))
                or str(guide["approved_by"]) != "7697990226"
                or int(guide["verified_successes"]) < 1
                or int(guide["auto_after_occurrences"]) < 2
                or guide["status"] != "active"
                or not isinstance(guide["procedure"], list)
                or not isinstance(guide["verification"], list)
                or len(json.dumps(guide).encode("utf-8")) > 4000):
            raise AgentError("Jarvis repair-book guide failed strict validation.")
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    index_path = STATE_DIR / ("repair-book-index-" + str(os.getpid()))
    env = os.environ.copy()
    env["GIT_INDEX_FILE"] = str(index_path)
    def git_index(*args: str, input_data: bytes | None = None) -> str:
        proc = subprocess.run(
            ["git", *args], cwd=ROOT, env=env, input=input_data,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
        )
        if proc.returncode:
            raise AgentError((proc.stderr or proc.stdout).decode("utf-8", "replace")[:1200])
        return proc.stdout.decode("utf-8", "replace").strip()
    try:
        for attempt in range(1):
            fetch_branch()
            parent = run_git("rev-parse", f"origin/{BRANCH}")
            try:
                current = json.loads(run_git("show", f"{parent}:{target}"))
            except (AgentError, json.JSONDecodeError):
                current = {"schema_version": 1, "guides": []}
            if (not isinstance(current, dict) or current.get("schema_version") != 1
                    or not isinstance(current.get("guides"), list)):
                raise AgentError("Remote repair book schema is invalid.")
            foundations = current.get("foundations")
            if not isinstance(foundations, list) or not foundations or len(foundations) > 32:
                raise AgentError("Canonical Jarvis foundations are missing or invalid; refusing to publish a reduced repair book.")
            foundation_ids = set()
            for foundation in foundations:
                if (not isinstance(foundation, dict)
                        or not re.fullmatch(r"[a-z0-9-]{1,64}", str(foundation.get("id", "")))
                        or foundation["id"] in foundation_ids
                        or not isinstance(foundation.get("version"), int)
                        or foundation["version"] < 1
                        or not isinstance(foundation.get("title"), str)
                        or not foundation["title"].strip()
                        or len(foundation["title"]) > 120):
                    raise AgentError("Canonical Jarvis foundation identity/version is invalid.")
                foundation_ids.add(foundation["id"])
                content = foundation.get("rules", foundation.get("steps"))
                if (not isinstance(content, list) or not content or len(content) > 32
                        or any(not isinstance(rule, str) or not rule.strip() or len(rule) > 600
                               for rule in content)):
                    raise AgentError("Canonical Jarvis foundation rules/steps are invalid.")
            if len(json.dumps(foundations, ensure_ascii=False).encode("utf-8")) > 32 * 1024:
                raise AgentError("Canonical Jarvis foundations exceed the safe size limit.")
            merged = {}
            for item in current["guides"]:
                if isinstance(item, dict) and re.fullmatch(r"[0-9a-f]{64}", str(item.get("problem_signature", ""))):
                    merged[item["problem_signature"]] = item
            for guide in incoming["guides"]:
                merged.setdefault(guide["problem_signature"], guide)
            manual_recoveries = {}
            for item in current.get("manual_recoveries", []):
                if isinstance(item, dict) and re.fullmatch(r"[A-Za-z0-9_-]{8,100}", str(item.get("incident_id", ""))):
                    manual_recoveries[item["incident_id"]] = item
            for item in incoming.get("manual_recoveries", []):
                manual_recoveries.setdefault(item["incident_id"], item)
            lessons = current.get("lessons", [])
            if not isinstance(lessons, list):
                lessons = []
            document = {"schema_version": 1, "foundations": foundations,
                        "guides": list(merged.values())[-200:],
                        "lessons": lessons[-100:],
                        "manual_recoveries": list(manual_recoveries.values())[-200:]}
            body = (json.dumps(document, sort_keys=True, indent=2) + "\n").encode("utf-8")
            blob = git_index("hash-object", "-w", "--stdin", input_data=body)
            git_index("read-tree", parent)
            git_index("update-index", "--add", "--cacheinfo", "100644," + blob + "," + target)
            tree = git_index("write-tree")
            commit = git_index("commit-tree", tree, "-p", parent,
                               "-m", "Update verified Jarvis repair book")
            push = run_bounded(
                ["git", "push", "origin", commit + ":refs/heads/" + BRANCH],
                cwd=ROOT, env=push_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30,
            )
            if push.returncode == 0:
                if outbox.is_file() and hashlib.sha256(outbox.read_bytes()).digest() == hashlib.sha256(raw).digest():
                    outbox.unlink()
                return
            detail = (push.stdout or "").lower()
            if attempt == 3 or not any(term in detail for term in
                                       ("non-fast-forward", "fetch first", "rejected")):
                raise AgentError((push.stdout or "Jarvis repair-book push failed")[:1200])
        raise AgentError("Jarvis repair-book sync did not converge.")
    finally:
        try:
            index_path.unlink()
        except FileNotFoundError:
            pass
AUTO_SYNC_MAX_FILES = 128
AUTO_SYNC_MAX_PENDING = 5000
def _is_control_plane_path(rel: str) -> bool:
    """Keep request/report control data out of source-file auto-sync batches."""
    return (
        rel == REQUEST
        or rel == REPORT
        or rel == "tools/reports/agent-health.json"
        or rel.startswith("tools/requests/")
        or rel.startswith("tools/reports/")
    )


def auto_sync_remote_sources() -> None:
    """Reconcile remote commits against local HEAD, not only a moving sync marker.

    The old marker-only algorithm could permanently miss files when its marker
    advanced while a file was absent/held locally. HEAD..origin is the durable
    source-of-truth diff; pending paths are retained until safely applied.
    """
    state = load_state()
    remote_tip = run_git("rev-parse", f"origin/{BRANCH}")
    local_head = run_git("rev-parse", "HEAD")
    pending = state.get("auto_sync_pending", [])
    if not isinstance(pending, list):
        pending = []
    # Request manifests and reports are a control plane, never source-sync
    # candidates. Excluding them here avoids repeatedly reading hundreds of
    # large queue payloads during every 20-second poll cycle.
    pending = [
        p for p in pending
        if isinstance(p, str) and not _is_control_plane_path(p)
    ][:AUTO_SYNC_MAX_PENDING]

    changed = run_git(
        "diff", "--name-only", "--no-renames", "--diff-filter=AMT",
        f"{local_head}..{remote_tip}", "--"
    ).splitlines()
    changed = [p for p in changed if not _is_control_plane_path(p)]
    deleted = run_git(
        "diff", "--name-only", "--no-renames", "--diff-filter=D",
        f"{local_head}..{remote_tip}", "--"
    ).splitlines()
    # Only the exact, reviewed legacy Jarvis filenames may be retired locally.
    deleted = [p for p in deleted if p in RETIRED_SOURCE_FILES]
    candidates = list(dict.fromkeys(pending + changed + deleted))[:AUTO_SYNC_MAX_PENDING]
    state["auto_sync_commit"] = remote_tip
    state["auto_sync_last_checked_at"] = int(time.time())
    if not candidates:
        state["auto_sync_pending"] = []
        state["auto_sync_last_applied"] = []
        save_state(state)
        return

    remaining = []
    applied = []
    for index, rel in enumerate(candidates):
        if index >= AUTO_SYNC_MAX_FILES:
            remaining.extend(candidates[index:])
            break
        try:
            target = safe_path(rel)
            remote_exists_for_path = run_bounded(
                ["git", "cat-file", "-e", f"{remote_tip}:{rel}"],
                cwd=ROOT, timeout=15
            ).returncode == 0
            if not remote_exists_for_path and rel not in RETIRED_SOURCE_FILES:
                print("AUTO-SYNC ignored unapproved remote deletion:", rel, flush=True)
                continue
            if rel in RETIRED_SOURCE_FILES:
                remote_exists = run_bounded(
                    ["git", "cat-file", "-e", f"{remote_tip}:{rel}"],
                    cwd=ROOT, timeout=15
                ).returncode == 0
                if not remote_exists:
                    if target.is_symlink():
                        remaining.append(rel)
                        print("AUTO-SYNC preserved retired symlink:", rel, flush=True)
                        continue
                    if not target.exists():
                        applied.append(rel + " (already absent)")
                        continue
                    if not target.is_file():
                        remaining.append(rel)
                        print("AUTO-SYNC preserved non-regular retired path:", rel, flush=True)
                        continue
                    local_blob = run_bounded(
                        ["git", "show", f"{local_head}:{rel}"],
                        cwd=ROOT, timeout=15, text=False
                    )
                    if (local_blob.returncode != 0
                            or not isinstance(local_blob.stdout, bytes)
                            or target.read_bytes() != local_blob.stdout):
                        remaining.append(rel)
                        print("AUTO-SYNC preserved locally changed retired file:", rel, flush=True)
                        continue
                    STATE_DIR.mkdir(parents=True, exist_ok=True)
                    backup_root = STATE_DIR / "backups" / (
                        "retired-source-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
                    )
                    backup = backup_root / rel
                    backup.parent.mkdir(parents=True, exist_ok=True)
                    old_bytes = target.read_bytes()
                    backup.write_bytes(old_bytes)
                    if backup.read_bytes() != old_bytes:
                        raise AgentError("Retired-source backup verification failed: " + rel)
                    target.unlink()
                    if target.exists():
                        raise AgentError("Retired-source deletion verification failed: " + rel)
                    applied.append(rel + " (retired; backup=" + str(backup) + ")")
                    continue
            raw = run_bounded(
                ["git", "show", f"{remote_tip}:{rel}"], cwd=ROOT,
                timeout=25, text=False
            )
            if raw.returncode != 0 or not isinstance(raw.stdout, bytes):
                remaining.append(rel)
                print("AUTO-SYNC held unreadable remote file:", rel, flush=True)
                continue
            if len(raw.stdout) > MAX_FILE_BYTES:
                remaining.append(rel)
                print("AUTO-SYNC deferred oversized file (kept pending):", rel,
                      "bytes=" + str(len(raw.stdout)), "limit=" + str(MAX_FILE_BYTES), flush=True)
                continue
            incoming = raw.stdout.decode("utf-8")
            validate_text(rel, incoming)
            if target.is_symlink():
                remaining.append(rel)
                print("AUTO-SYNC preserved symbolic link:", rel, flush=True)
                continue
            if target.is_file() and target.read_bytes() == raw.stdout:
                applied.append(rel + " (already current)")
                continue
            if not target.exists():
                # Do not resurrect a file intentionally absent from the local
                # worktree when it is already part of the device's committed HEAD.
                tracked_locally = run_bounded(
                    ["git", "cat-file", "-e", f"{local_head}:{rel}"],
                    cwd=ROOT, timeout=15
                )
                if tracked_locally.returncode == 0:
                    remaining.append(rel)
                    print("AUTO-SYNC preserved locally missing tracked file:", rel,
                          flush=True)
                    continue
            STATE_DIR.mkdir(parents=True, exist_ok=True)
            if target.is_file():
                backup_root = STATE_DIR / "backups" / (
                    "auto-sync-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
                )
                backup = backup_root / rel
                backup.parent.mkdir(parents=True, exist_ok=True)
                old_bytes = target.read_bytes()
                backup.write_bytes(old_bytes)
                if backup.read_bytes() != old_bytes:
                    raise AgentError("AUTO-SYNC backup verification failed: " + rel)
            target.parent.mkdir(parents=True, exist_ok=True)
            temp_target = target.with_name(target.name + ".auto-sync-tmp")
            temp_target.write_bytes(raw.stdout)
            os.replace(temp_target, target)
            validate_text(rel, target.read_text(encoding="utf-8"))
            applied.append(rel)
        except (AgentError, OSError, UnicodeError, subprocess.SubprocessError) as exc:
            remaining.append(rel)
            print("AUTO-SYNC held file:", rel, type(exc).__name__,
                  str(exc)[:180], flush=True)

    state["auto_sync_pending"] = list(dict.fromkeys(remaining))[:AUTO_SYNC_MAX_PENDING]
    state["auto_sync_last_applied"] = applied[-AUTO_SYNC_MAX_FILES:]
    save_state(state)
    if applied:
        print("AUTO-SYNC applied:", ", ".join(applied), flush=True)
    if remaining:
        print("AUTO-SYNC pending/conflicted files:", ", ".join(remaining[:12]),
              flush=True)
    # Reload only when the agent source was actually replaced. An "already current"
    # entry is not an update: treating it as one causes an endless exec/reload loop
    # whenever tools/mythveil_agent.py remains in HEAD..origin's diff.
    agent_update_applied = "tools/mythveil_agent.py" in applied
    if agent_update_applied:
        _AGENT_RELOAD_PENDING.set()
        print("AUTO-SYNC installed validated agent update; reload deferred until all request workers finish.", flush=True)
def process_queued_request(req: dict) -> None:
    request_id = req["request_id"]
    action = req["action"]
    safe_actions = {
        "inspect_creator_replacement_jobs", "tool_manager_audit", "tool_manager_install",
        "zeroclaw_runtime_check",
        "openfilm_runtime_check", "status", "fast_forward_git_metadata", "syntax_check", "offline_regression",
        "candidate_browser_setup", "jarvis_operations_test", "animation_test",
        "an_pipeline_test", "animation_preview", "how_whatif_test", "agnes_runtime_check",
        "agnes_source_check", "agnes_adapter_test", "ai_pipeline_test", "pr_offline_test",
        "self_test", "inspect_creator_integration", "inspect_android_candidates",
        "inspect_runtime", "inspect_why_idea_failure", "jarvis_runtime_check", "jarvis_self_test", "jarvis_cloud_smoke", 
         "phonon_cpu_probe", "audio_diagnostic", "apply_changes", "rollback_change",
        "test_pipeline", "pipeline_test", "sync_manual_copy", "verify_jarvis_event", "inspect_e2e_report",
        "inspect_job_artifacts", "clear_creator_error_logs", "restart_creator_supervisor", "reconcile_stale_runtime_activity",
        "restore_agent_admin_supervision", "start_creator_replacements",
        "restart_admin_supervised", "admin_telegram_health_check", "admin_post_restart_audit",
        "inspect_source_file", "end_to_end_test", "how_provider_smoke_test",
        "rename_creator_display", "reconcile_stale_reservation", "pause_creator",
        "resume_creator", "gallery_hide_mythveil", "gallery_publish_inbox", "storage_audit",
        "provider_fallback_patch", "patch_how_whatif_creator",
        "patch_how_whatif_docs", "patch_how_whatif_renderer", "patch_creator_bot",
        "delete_creator2_failed_script_jobs", "legacy_cleanup",
    }
    code, summary = 2, "Blocked safely: action is not permitted in automatic mode."
    if action in safe_actions:
        stop = threading.Event()
        def heartbeat() -> None:
            while not stop.wait(60):
                try:
                    publish_agent_health("healthy", "Concurrent request active: " + action + " (" + request_id + ").")
                except Exception as exc:
                    print("Request heartbeat deferred:", type(exc).__name__, str(exc)[:180], flush=True)
        thread = threading.Thread(target=heartbeat, name="request-heartbeat-" + request_id[:12], daemon=True)
        thread.start()
        try:
            publish_report(req, 0, "RUNNING: concurrent queue accepted " + action + ".", "running")
            if action in _PACKAGE_ACTIONS:
                with _PACKAGE_INSTALL_LOCK:
                    code, summary = perform(req)
            elif action in {
                "apply_changes", "rollback_change", "provider_fallback_patch", "patch_how_whatif_creator",
                "patch_how_whatif_docs", "patch_how_whatif_renderer", "patch_creator_bot",
                "legacy_cleanup", "delete_creator2_failed_script_jobs", 
            }:
                with _CONTROL_MUTATION_LOCK:
                    code, summary = perform(req)
            else:
                code, summary = perform(req)
        except Exception as exc:
            code, summary = 1, type(exc).__name__ + ": " + str(exc)[:1000]
        finally:
            stop.set()
            thread.join(timeout=5)
    status = "passed" if code == 0 else ("blocked" if code == 2 else "failed")
    try:
        pending_path = persist_pending_report(req, code, summary)
    except Exception as exc:
        detail = "Could not persist execution result; refusing to redispatch: " + type(exc).__name__ + ": " + str(exc)[:180]
        try:
            update_request_state(request_id, "report_storage_failed", detail)
        except Exception as state_exc:
            print("CRITICAL: report persistence and request-state recording both failed:",
                  request_id, type(state_exc).__name__, str(state_exc)[:180], flush=True)
        print("CRITICAL: request result was not durably recorded; manual reconciliation required:",
              request_id, detail, flush=True)
        return
    try:
        update_request_state(request_id, "report_pending",
                             "Execution finished; durable report is awaiting GitHub delivery.")
    except Exception as exc:
        print("Request report is safely stored; local state update deferred:",
              request_id, type(exc).__name__, str(exc)[:180], flush=True)
    try:
        deliver_pending_report(pending_path)
        print("Completed queued request " + request_id + ": " + status + " (report delivered)", flush=True)
    except Exception as exc:
        detail = type(exc).__name__ + ": " + str(exc)[:220]
        try:
            update_request_state(request_id, "report_pending", detail)
        except Exception as state_exc:
            print("Pending report retained; state update also deferred:",
                  request_id, type(state_exc).__name__, str(state_exc)[:180], flush=True)
        print("Request execution finished but report delivery is pending:",
              request_id, type(exc).__name__, str(exc)[:240], flush=True)

def cycle() -> None:
    verify_repo()
    fetch_branch()
    retry_pending_reports()
    try:
        auto_sync_remote_sources()
    except Exception as exc:
        print("AUTO-SYNC deferred; request polling continues:", type(exc).__name__, str(exc)[:240], flush=True)
    # Drain mode still syncs source and retries durable reports, but it must
    # not rescan hundreds of immutable request manifests every poll. Existing
    # workers are joined below; new queue dispatch remains disabled until restart.
    with _REQUEST_FUTURES_LOCK:
        for rid in [key for key, future in _REQUEST_FUTURES.items() if future.done()]:
            future = _REQUEST_FUTURES.pop(rid)
            _REQUEST_FUTURE_ACTIONS.pop(rid, None)
            try:
                future.result()
            except Exception as exc:
                print("Request worker escaped handler:", rid, type(exc).__name__, str(exc)[:200], flush=True)
    state = load_state()
    statuses = state.get("request_statuses", {})
    if not isinstance(statuses, dict):
        statuses = {}
    if _AGENT_DRAINING.is_set():
        print("Agent is draining; no new queue requests will be dispatched.", flush=True)
        return
    requests = read_requests()
    submitted = 0
    if _AGENT_RELOAD_PENDING.is_set():
        print("Agent reload pending; pausing new dispatch until in-flight workers drain.", flush=True)
        return
    with _REQUEST_FUTURES_LOCK:
        for req in requests:
            rid = req["request_id"]
            if (STATE_DIR / "pending-reports" / (rid + ".json")).is_file():
                continue
            record = statuses.get(rid, {})
            status = record.get("status") if isinstance(record, dict) else None
            future = _REQUEST_FUTURES.get(rid)
            if future is not None:
                if not future.done():
                    continue
                # A worker can finish after this dispatch cycle's initial state
                # snapshot. Refresh its durable status before considering replay;
                # otherwise a just-completed immutable request can be submitted twice.
                state = load_state()
                statuses = state.get("request_statuses", {})
                record = statuses.get(rid, {}) if isinstance(statuses, dict) else {}
                status = record.get("status") if isinstance(record, dict) else None
            if status in {"passed", "failed", "blocked", "report_storage_failed"}:
                continue
            # Local state can be lost or lag behind a completed worker. The
            # request-specific GitHub report is the durable idempotency record.
            # Never replay a request that already has a terminal or running report.
            try:
                remote_status, remote_summary = remote_request_report_status(rid)
            except Exception as exc:
                print("Durable request report lookup deferred; dispatch withheld:",
                      rid, type(exc).__name__, str(exc)[:180], flush=True)
                continue
            if remote_status in {"passed", "failed", "blocked", "report_storage_failed", "invalid_manifest"}:
                update_request_state(
                    rid, remote_status,
                    "Recovered durable GitHub report status; " + remote_summary[:220]
                )
                continue
            if remote_status == "running":
                update_request_state(
                    rid, "running",
                    "Existing durable report records an execution; duplicate dispatch withheld."
                )
                continue
            active = sum(1 for item in _REQUEST_FUTURES.values() if not item.done())
            if active >= MAX_CONCURRENT_REQUESTS:
                break
            package_busy = any(
                not item.done() and _REQUEST_FUTURE_ACTIONS.get(key) in _PACKAGE_ACTIONS
                for key, item in _REQUEST_FUTURES.items()
            )
            if req["action"] in _PACKAGE_ACTIONS and package_busy:
                continue
            update_request_state(rid, "running", "Dispatched to a concurrent worker.")
            _REQUEST_FUTURES[rid] = _REQUEST_EXECUTOR.submit(process_queued_request, req)
            _REQUEST_FUTURE_ACTIONS[rid] = req["action"]
            submitted += 1
    active = sum(1 for future in _REQUEST_FUTURES.values() if not future.done())
    print("Multi-slot dispatcher: submitted=" + str(submitted) + " active=" + str(active) + "/" + str(MAX_CONCURRENT_REQUESTS), flush=True)
    if not submitted and not active:
        try:
            sync_jarvis_repair_book()
        except Exception as exc:
            print("Jarvis repair-book sync deferred:", type(exc).__name__, str(exc)[:240], flush=True)

def maybe_restart_agent_after_workers() -> None:
    if not _AGENT_RELOAD_PENDING.is_set():
        return
    with _REQUEST_FUTURES_LOCK:
        active = [rid for rid, future in _REQUEST_FUTURES.items() if not future.done()]
    if active:
        print("Agent self-reload deferred; active request workers:", ", ".join(active[:8]), flush=True)
        return
    _AGENT_RELOAD_PENDING.clear()
    print("All request workers finished; safely reloading the updated Agent process.", flush=True)
    os.execv(sys.executable, [sys.executable, str(Path(__file__).resolve())])

def report_cycle_exception(exc: Exception) -> None:
    try:
        if not ROOT.is_dir() or run_git("rev-parse", "--show-toplevel") != str(ROOT):
            return
        if run_git("branch", "--show-current") != BRANCH:
            return
        if run_git("remote", "get-url", "origin") != REMOTE:
            return
        fetch_branch()
        req = read_request()
        if not req:
            return
        state = load_state()
        detail = type(exc).__name__ + ": " + str(exc)[:700]
        signature = req["request_id"] + "|" + detail
        now = time.time()
        last_at = float(state.get("last_error_report_at", 0) or 0)
        if state.get("last_error_signature") == signature and now - last_at < 300:
            return
        publish_report(req, 1, "Agent cycle error: " + detail, "failed")
        state["last_error_signature"] = signature
        state["last_error_report_at"] = now
        save_state(state)
    except Exception as report_exc:
        print("Could not publish diagnostic report: " + type(report_exc).__name__ + ": " + str(report_exc)[:300], flush=True)
def ensure_watchdog_service() -> None:
    """Retire the redundant watchdog; runit already supervises the Agent process."""
    prefix_value = os.environ.get("PREFIX", "")
    if "com.termux" not in prefix_value:
        return
    prefix = Path(prefix_value)
    service = prefix / "var" / "service" / "mythveil-agent-watchdog"
    run_file = service / "run"
    if not run_file.exists():
        return
    if run_file.is_symlink() or not run_file.is_file():
        print("Watchdog service path is not a regular file; preserving it.", flush=True)
        return
    old = run_file.read_text(encoding="utf-8", errors="replace")
    if "MYTHVEIL_AGENT_WATCHDOG_V1" not in old:
        print("Unknown watchdog run script exists; preserving it.", flush=True)
        return
    sv = shutil.which("sv")
    if not sv:
        print("runit sv unavailable; redundant watchdog retirement deferred.", flush=True)
        return
    result = subprocess.run(
        [sv, "down", "mythveil-agent-watchdog"],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=20, check=False,
    )
    if result.returncode not in (0, 1):
        print("Watchdog stop failed; preserving launcher:", (result.stdout or "")[:220], flush=True)
        return
    backup = STATE_DIR / "backups" / (
        "retired-watchdog-run-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    backup.parent.mkdir(parents=True, exist_ok=True)
    backup.write_text(old, encoding="utf-8")
    if backup.read_text(encoding="utf-8") != old:
        print("Watchdog backup verification failed; launcher preserved.", flush=True)
        return
    run_file.unlink()
    print("Redundant watchdog stopped and launcher retired; runit remains the Agent supervisor.", flush=True)

def main() -> int:
    once = "--once" in sys.argv[1:]
    if not acquire_agent_lock():
        print("Another Mythveil development agent already holds the singleton lock; exiting.", flush=True)
        return 0

    def request_drain(signum, frame):
        if not _AGENT_DRAINING.is_set():
            print("Agent shutdown requested; entering durable queue drain.", flush=True)
            _AGENT_DRAINING.set()

    signal.signal(signal.SIGTERM, request_drain)
    signal.signal(signal.SIGINT, request_drain)
    try:
        ensure_watchdog_service()
    except Exception as watchdog_exc:
        print("Redundant watchdog retirement deferred:", type(watchdog_exc).__name__,
              str(watchdog_exc)[:220], flush=True)
    print(f"Mythveil GitHub bridge compatibility worker build {AGENT_BUILD} active; polling every {POLL_SECONDS}s; Jarvis owns the maintenance cycle.", flush=True)
    while True:
        try:
            publish_agent_health("draining" if _AGENT_DRAINING.is_set() else "polling",
                                 "Draining active requests." if _AGENT_DRAINING.is_set()
                                 else "Polling the private integration-branch request channel.")
        except Exception as health_exc:
            print("Agent heartbeat publish deferred:", type(health_exc).__name__,
                  str(health_exc)[:240], flush=True)
        try:
            cycle()
            if not _AGENT_DRAINING.is_set():
                try:
                    publish_agent_health("healthy", "Request poll cycle completed.")
                except Exception as health_exc:
                    print("Agent heartbeat publish deferred:", type(health_exc).__name__,
                          str(health_exc)[:240], flush=True)
        except Exception as exc:
            print(f"Agent paused this cycle: {type(exc).__name__}: {str(exc)[:500]}", flush=True)
            try:
                publish_agent_health("degraded", type(exc).__name__ + ": " + str(exc)[:350])
            except Exception as health_exc:
                print("Independent health report also failed:", type(health_exc).__name__,
                      str(health_exc)[:240], flush=True)
            report_cycle_exception(exc)
        if not _AGENT_DRAINING.is_set():
            try:
                process_admin_code_reload()
            except Exception as exc:
                print("Admin reload monitor error:", type(exc).__name__,
                      str(exc)[:300], flush=True)
            try:
                process_creator_supervisor_reload()
            except Exception as exc:
                print("Creator Supervisor reload monitor error:", type(exc).__name__,
                      str(exc)[:300], flush=True)
            try:
                maybe_restart_agent_after_workers()
            except Exception as exc:
                print("Deferred Agent reload error:", type(exc).__name__, str(exc)[:300], flush=True)
        if once:
            return 0
        if _AGENT_DRAINING.is_set():
            with _REQUEST_FUTURES_LOCK:
                active = [rid for rid, future in _REQUEST_FUTURES.items() if not future.done()]
            if active:
                print("Agent drain waiting for active requests:", ", ".join(active[:8]), flush=True)
                time.sleep(5)
                continue
            try:
                cycle()  # retries durable reports; the drain gate forbids new dispatch
            except Exception as exc:
                print("Final drain poll deferred:", type(exc).__name__, str(exc)[:220], flush=True)
            with _REQUEST_FUTURES_LOCK:
                active = [rid for rid, future in _REQUEST_FUTURES.items() if not future.done()]
            if active:
                continue
            try:
                publish_agent_health("sleeping", "All active requests drained; restarting after 20 seconds.")
            except Exception:
                pass
            print("Agent drain complete; exiting cleanly under Jarvis/run supervision.", flush=True)
            _REQUEST_EXECUTOR.shutdown(wait=True)
            return 0
        time.sleep(POLL_SECONDS)
if __name__ == "__main__":
    raise SystemExit(main())
