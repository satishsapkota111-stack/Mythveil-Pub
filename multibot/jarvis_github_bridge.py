"""Run the existing private GitHub device bridge as a Jarvis-owned async service.

The legacy agent module remains the implementation source for its carefully
bounded GitHub queue, validation, report and sync operations. Jarvis owns its
poll cycle, singleton, maintenance restart and drain; no second agent process
or independent four-hour timer is started.
"""
from __future__ import annotations

import asyncio
import ast
import hashlib
import importlib.util
import json
import os
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
AGENT_PATH = ROOT / "tools" / "mythveil_agent.py"
RUNTIME_FILES = (
    "multibot/jarvis_runtime.py",
    "multibot/jarvis_service.py",
    "multibot/jarvis_telegram_host.py",
    "multibot/jarvis_telegram.py",
    "multibot/jarvis_github_bridge.py",
    "multibot/jarvis_legacy_services.py",
    "multibot/jarvis_operations.py",
    "multibot/jarvis_operations_evidence.py",
    "multibot/jarvis_notifications.py",
    "multibot/jarvis.py",
    "multibot/telegram_runtime.py",
    "multibot/control.py",
    "multibot/supervisor.py",
    "admin/legacy_admin/admin_bot.py",
)


def load_agent_module():
    name = "mythveil_jarvis_github_bridge_agent"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, AGENT_PATH)
    if spec is None or spec.loader is None:
        raise ImportError("Could not load the private GitHub bridge module.")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(name, None)
        raise
    return module


class JarvisGitHubBridge:
    def __init__(self, agent: Any | None = None, request_restart=None,
                 state_path: Path | str | None = None):
        self.agent = agent or load_agent_module()
        self.request_restart = request_restart
        self._poll_task: asyncio.Task | None = None
        self._watchdog_task: asyncio.Task | None = None
        self._draining = False
        self._last_cycle_started: float | None = None
        self._last_cycle_finished: float | None = None
        self._cycle_in_progress = False
        self._health_publish_error: str | None = None
        self._last_cycle_error: str | None = None
        self._consecutive_failures = 0
        self._poll_restarts = 0
        self.health_path = Path.home() / ".cache" / "mythveil-jarvis" / "github-bridge-health.json"
        self._cycle_lock = asyncio.Lock()
        self._source_fingerprints: tuple[str, str, str, str, str, str] | None = None
        self._restart_requested = False
        self.state_path = Path(state_path) if state_path else (
            Path.home() / ".cache" / "mythveil-jarvis" / "self-update.json"
        )
        self._boot_fingerprint: str | None = None
        self.snapshot_root = self.state_path.parent / "last-good-snapshots"

    @staticmethod
    def _fingerprint_id(value: tuple[str, ...]) -> str:
        return hashlib.sha256(json.dumps(list(value), separators=(",", ":")).encode("utf-8")).hexdigest()

    def _read_update_state(self) -> dict[str, Any]:
        try:
            value = json.loads(self.state_path.read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
        except FileNotFoundError:
            return {}
        except (OSError, UnicodeError, json.JSONDecodeError):
            # A corrupt state file must not prevent Jarvis from starting. The
            # current source fingerprint becomes a fresh baseline instead.
            return {}

    def _write_update_state(self, value: dict[str, Any]) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(
            prefix="self-update-", suffix=".tmp", dir=str(self.state_path.parent)
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(value, handle, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temporary, 0o600)
            os.replace(temporary, self.state_path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def _snapshot_files(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys((*RUNTIME_FILES, str(AGENT_PATH.relative_to(ROOT)))))

    def _create_last_good_snapshot(self, fingerprint: str) -> str:
        self.snapshot_root.mkdir(parents=True, exist_ok=True)
        if self.snapshot_root.is_symlink():
            raise RuntimeError("Last-known-good snapshot directory is unsafe.")
        temporary = Path(tempfile.mkdtemp(prefix="snapshot-", dir=str(self.snapshot_root)))
        entries = []
        try:
            for relative in self._snapshot_files():
                source = ROOT / relative
                if (not source.is_file() or source.is_symlink()
                        or not source.resolve().is_relative_to(ROOT.resolve())):
                    raise RuntimeError("Cannot snapshot missing or unsafe Jarvis source: " + relative)
                payload = source.read_bytes()
                target = temporary / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(payload)
                os.chmod(target, source.stat().st_mode & 0o777)
                entries.append({
                    "path": relative,
                    "sha256": hashlib.sha256(payload).hexdigest(),
                    "mode": source.stat().st_mode & 0o777,
                })
            manifest = {
                "schema_version": 1,
                "fingerprint": fingerprint,
                "created_at": time.time(),
                "files": entries,
            }
            manifest_path = temporary / "manifest.json"
            manifest_path.write_text(json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8")
            os.chmod(manifest_path, 0o600)
            snapshot_id = "snapshot-" + fingerprint
            destination = self.snapshot_root / snapshot_id
            if destination.is_symlink():
                raise RuntimeError("Existing last-known-good snapshot path is a symlink.")
            if destination.exists():
                if not destination.is_dir():
                    raise RuntimeError("Existing last-known-good snapshot path is not a directory.")
                shutil.rmtree(temporary)
                return snapshot_id
            os.replace(temporary, destination)
            return snapshot_id
        except Exception:
            shutil.rmtree(temporary, ignore_errors=True)
            raise

    def _restore_last_good_snapshot(self, state: dict[str, Any]) -> None:
        snapshot_id = state.get("last_good_snapshot")
        if not isinstance(snapshot_id, str) or not re.fullmatch(r"snapshot-[0-9a-f]{64}", snapshot_id):
            raise RuntimeError("Jarvis has no valid last-known-good snapshot; refusing an unsafe rollback.")
        snapshot = self.snapshot_root / snapshot_id
        if self.snapshot_root.is_symlink() or snapshot.is_symlink() or not snapshot.is_dir():
            raise RuntimeError("Last-known-good snapshot is missing or unsafe.")
        manifest_path = snapshot / "manifest.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            raise RuntimeError("Last-known-good snapshot manifest is missing or unsafe.")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("schema_version") != 1 or not isinstance(manifest.get("files"), list):
            raise RuntimeError("Last-known-good snapshot manifest has an unsupported schema.")
        allowed = set(self._snapshot_files())
        entries = manifest["files"]
        if (len(entries) != len(allowed)
                or {item.get("path") for item in entries if isinstance(item, dict)} != allowed):
            raise RuntimeError("Last-known-good snapshot file set does not match the recovery allowlist.")
        verified = []
        for item in entries:
            relative = item["path"]
            if not isinstance(relative, str) or relative not in allowed:
                raise RuntimeError("Snapshot contains a path outside the recovery allowlist.")
            source = snapshot / relative
            if (source.is_symlink() or not source.is_file()
                    or not source.resolve().is_relative_to(snapshot.resolve())):
                raise RuntimeError("Snapshot source is missing or unsafe: " + relative)
            payload = source.read_bytes()
            if hashlib.sha256(payload).hexdigest() != item.get("sha256"):
                raise RuntimeError("Snapshot hash verification failed: " + relative)
            target = ROOT / relative
            if target.is_symlink() or not target.parent.resolve().is_relative_to(ROOT.resolve()):
                raise RuntimeError("Refusing to restore through an unsafe source path: " + relative)
            verified.append((relative, payload, int(item.get("mode", 0o600)) & 0o777))
        # Validate every snapshot byte before replacing any live source.
        for relative, payload, mode in verified:
            target = ROOT / relative
            descriptor, temporary = tempfile.mkstemp(prefix=".jarvis-rollback-", dir=str(target.parent))
            try:
                with os.fdopen(descriptor, "wb") as handle:
                    handle.write(payload)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.chmod(temporary, mode)
                os.replace(temporary, target)
            finally:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass
        state.update({
            "schema_version": 1,
            "status": "rollback_restored",
            "rollback_at": time.time(),
            "rollback_reason": "Updated Jarvis process failed before healthy confirmation.",
            "rollback_fingerprint": state.get("last_good_fingerprint"),
        })
        state.pop("candidate_fingerprint", None)
        state.pop("boot_fingerprint", None)
        state.pop("boot_matches_candidate", None)
        self._write_update_state(state)

    def _verify_boot_candidate(self, current: str) -> bool:
        state = self._read_update_state()
        status = state.get("status")
        if status == "booting":
            self._restore_last_good_snapshot(state)
            self._boot_fingerprint = state.get("last_good_fingerprint")
            return True
        if status == "restart_pending":
            expected = state.get("candidate_fingerprint")
            state["status"] = "booting"
            state["boot_fingerprint"] = current
            state["boot_matches_candidate"] = bool(expected and expected == current)
            state["boot_attempts"] = int(state.get("boot_attempts", 0) or 0) + 1
            state["boot_started_at"] = time.time()
            state["last_error"] = None if expected == current else "Source changed again between restart request and boot; validating the actual boot snapshot."
            self._write_update_state(state)
        elif not state.get("last_good_fingerprint"):
            self._write_update_state({
                "schema_version": 1, "status": "healthy",
                "last_good_fingerprint": current, "updated_at": time.time(),
                "boot_attempts": 0,
            })
        self._boot_fingerprint = current
        return False

    def mark_healthy(self) -> None:
        """Commit a new code fingerprint only after all Jarvis services start."""
        if self._boot_fingerprint is None:
            return
        state = self._read_update_state()
        snapshot_id = self._create_last_good_snapshot(self._boot_fingerprint)
        state.update({
            "schema_version": 1, "status": "healthy",
            "last_good_snapshot": snapshot_id,
            "last_good_fingerprint": self._boot_fingerprint,
            "updated_at": time.time(), "boot_attempts": 0,
            "last_error": None,
        })
        for key in ("candidate_fingerprint", "previous_fingerprint", "boot_fingerprint",
                    "boot_matches_candidate", "boot_started_at", "launch_attempts"):
            state.pop(key, None)
        self._write_update_state(state)

    def _fingerprints(self) -> tuple[str, str, str, str, str, str]:
        admin = self.agent.admin_code_fingerprint()
        supervisor = self.agent.creator_supervisor_code_fingerprint()
        creator_digest = hashlib.sha256()
        for relative in sorted(
            item for item in self.agent.EXACT_FILES if item.startswith("creator/")
        ):
            target = ROOT / relative
            creator_digest.update(relative.encode("utf-8") + b"\\0")
            if target.is_file() and not target.is_symlink():
                creator_digest.update(target.read_bytes())
            else:
                creator_digest.update(b"[missing]")
            creator_digest.update(b"\\0")
        engine_digest = hashlib.sha256()
        for relative in sorted(
            item for item in self.agent.EXACT_FILES if item.startswith("engine/")
        ):
            target = ROOT / relative
            engine_digest.update(relative.encode("utf-8") + b"\\0")
            if target.is_file() and not target.is_symlink():
                engine_digest.update(target.read_bytes())
            else:
                engine_digest.update(b"[missing]")
            engine_digest.update(b"\\0")
        runtime_digest = hashlib.sha256()
        for relative in RUNTIME_FILES:
            target = ROOT / relative
            runtime_digest.update(relative.encode("utf-8") + b"\\0")
            if target.is_file() and not target.is_symlink():
                runtime_digest.update(target.read_bytes())
            else:
                runtime_digest.update(b"[missing]")
            runtime_digest.update(b"\\0")
        # The bridge dynamically imports the device Agent module once per Jarvis
        # process. Include that source in the fingerprint: otherwise a bootstrap
        # update can leave Jarvis executing an obsolete action allowlist forever.
        agent_digest = hashlib.sha256()
        agent_digest.update(str(AGENT_PATH.relative_to(ROOT)).encode("utf-8") + b"\\0")
        if AGENT_PATH.is_file() and not AGENT_PATH.is_symlink():
            agent_digest.update(AGENT_PATH.read_bytes())
        else:
            agent_digest.update(b"[missing-or-unsafe]")
        return (
            admin, supervisor, creator_digest.hexdigest(),
            engine_digest.hexdigest(), runtime_digest.hexdigest(),
            agent_digest.hexdigest(),
        )

    def _validate_synced_sources(self) -> None:
        self.agent.validate_admin_sources()
        self.agent.validate_creator_supervisor_source()
        for relative in sorted(set(
            item for item in self.agent.EXACT_FILES
            if item.startswith(("creator/", "engine/"))
        ) | set(RUNTIME_FILES)):
            target = ROOT / relative
            if not target.is_file() or target.is_symlink():
                if relative in RUNTIME_FILES:
                    raise RuntimeError("Required Jarvis runtime source is missing or unsafe: " + relative)
                continue
            source = target.read_text(encoding="utf-8")
            if target.suffix == ".py":
                # compile() catches context-sensitive compile errors that AST
                # parsing alone does not (for example, return outside a function).
                compile(source, relative, "exec")
            elif target.suffix == ".json":
                json.loads(source)

    def _request_safe_restart(self, candidate: str) -> None:
        if self._restart_requested:
            return
        state = self._read_update_state()
        state.update({
            "schema_version": 1, "status": "restart_pending",
            "previous_fingerprint": self._boot_fingerprint,
            "candidate_fingerprint": candidate,
            "restart_requested_at": time.time(),
            "restart_reason": "Jarvis-owned source fingerprint changed",
        })
        self._write_update_state(state)
        self._restart_requested = True
        if self.request_restart is not None:
            self.request_restart()

    async def _cycle_once(self) -> None:
        async with self._cycle_lock:
            await asyncio.to_thread(self.agent.cycle)
            current = await asyncio.to_thread(self._fingerprints)
            if self._source_fingerprints is not None and current != self._source_fingerprints:
                # Admin/Creator/Jarvis modules are imported in this process.
                # Validate the complete synced source set, then let Jarvis drain
                # all work and restart once to load the new code.
                await asyncio.to_thread(self._validate_synced_sources)
                self._source_fingerprints = current
                self._request_safe_restart(self._fingerprint_id(current))
            elif self._source_fingerprints is None:
                self._source_fingerprints = current

            # The legacy Agent sets this flag when its own source file changes.
            # Never execv() the Agent over the Jarvis process.
            reload_pending = getattr(self.agent, "_AGENT_RELOAD_PENDING", None)
            if reload_pending is not None and reload_pending.is_set():
                reload_pending.clear()
                self._request_safe_restart(self._fingerprint_id(current))

    def _install_recovery_bootstrap(self) -> bool:
        """Install the independent runit recovery wrapper once; never overwrite it later."""
        prefix = Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr"))
        service_dir = prefix / "var" / "service" / "mythveil-jarvis"
        if service_dir.is_symlink() or not service_dir.is_dir():
            return False
        target = service_dir / "run"
        source = ROOT / "tools" / "services" / "mythveil-jarvis" / "run"
        if target.is_symlink() or not target.is_file():
            return False
        if source.is_symlink() or not source.is_file():
            raise RuntimeError("Jarvis recovery bootstrap source is missing or unsafe.")
        existing = target.read_text(encoding="utf-8", errors="replace")
        if "MYTHVEIL_JARVIS_RECOVERY_BOOTSTRAP_V1" in existing:
            return False
        payload = source.read_bytes()
        descriptor, temporary = tempfile.mkstemp(
            prefix=".jarvis-run-bootstrap-", dir=str(service_dir)
        )
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temporary, 0o700)
            os.replace(temporary, target)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
        return True

    def _write_bridge_health(self, status: str, interval: int) -> None:
        self.health_path.parent.mkdir(parents=True, exist_ok=True)
        now = time.time()
        payload = {
            "schema_version": 1,
            "owner": "jarvis",
            "component": "github_bridge",
            "pid": os.getpid(),
            "status": status,
            "updated_at": now,
            "last_cycle_started_at": self._last_cycle_started,
            "last_cycle_finished_at": self._last_cycle_finished,
            "last_cycle_age_seconds": (
                max(0, now - self._last_cycle_finished)
                if self._last_cycle_finished is not None else None
            ),
            "consecutive_failures": self._consecutive_failures,
            "poll_task_restarts": self._poll_restarts,
            "last_error": self._last_cycle_error,
            "poll_interval_seconds": interval,
            "watchdog_interval_seconds": 20,
        }
        descriptor, temporary = tempfile.mkstemp(
            prefix="github-bridge-health-", suffix=".tmp",
            dir=str(self.health_path.parent),
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(temporary, 0o600)
            os.replace(temporary, self.health_path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def _publish_bridge_health(self, status: str, interval: int) -> None:
        try:
            self._write_bridge_health(status, interval)
            self._health_publish_error = None
        except Exception as exc:
            self._health_publish_error = type(exc).__name__ + ": " + str(exc)[:180]
            print("Jarvis bridge health publication failed:",
                  self._health_publish_error, flush=True)

    async def start(self) -> None:
        poll_alive = self._poll_task is not None and not self._poll_task.done()
        watchdog_alive = self._watchdog_task is not None and not self._watchdog_task.done()
        if poll_alive and watchdog_alive:
            return
        self._draining = False
        if poll_alive:
            # Repair only the missing watchdog; never create a second poller.
            self._watchdog_task = asyncio.create_task(
                self._watch_poll_task(), name="jarvis-github-bridge-watchdog"
            )
            return
        if watchdog_alive:
            # The live watchdog owns recovery of an exited poll task.
            return
        self.agent._AGENT_DRAINING.clear()
        # Jarvis owns lifecycle; retire the standalone Agent watchdog safely.
        try:
            await asyncio.to_thread(self.agent.ensure_watchdog_service)
        except Exception as exc:
            print("Jarvis watchdog retirement deferred:", type(exc).__name__,
                  str(exc)[:180], flush=True)
        await asyncio.to_thread(self.agent.verify_repo)
        await asyncio.to_thread(self.agent.fetch_branch)
        await asyncio.to_thread(self._install_recovery_bootstrap)
        self._source_fingerprints = await asyncio.to_thread(self._fingerprints)
        restored = await asyncio.to_thread(
            self._verify_boot_candidate, self._fingerprint_id(self._source_fingerprints)
        )
        if restored:
            raise RuntimeError("Jarvis restored its last-known-good source snapshot; exiting for a clean reload.")
        self._poll_task = asyncio.create_task(self._poll_loop(), name="jarvis-github-bridge")
        self._watchdog_task = asyncio.create_task(
            self._watch_poll_task(), name="jarvis-github-bridge-watchdog"
        )

    async def _poll_loop(self) -> None:
        interval = max(60, int(getattr(self.agent, "POLL_SECONDS", 180)))
        self._publish_bridge_health("starting", interval)
        while not self._draining:
            self._last_cycle_started = time.time()
            self._cycle_in_progress = True
            self._publish_bridge_health("polling", interval)
            try:
                await self._cycle_once()
                self._last_cycle_finished = time.time()
                self._cycle_in_progress = False
                self._last_cycle_error = None
                self._consecutive_failures = 0
                self._publish_bridge_health("running", interval)
            except asyncio.CancelledError:
                self._cycle_in_progress = False
                raise
            except Exception as exc:
                self._last_cycle_finished = time.time()
                self._cycle_in_progress = False
                self._last_cycle_error = type(exc).__name__ + ": " + str(exc)[:240]
                self._consecutive_failures += 1
                self._publish_bridge_health("degraded", interval)
                try:
                    await asyncio.to_thread(self.agent.report_cycle_exception, exc)
                except Exception:
                    pass
            if not self._draining:
                await asyncio.sleep(interval)
        self._publish_bridge_health("draining", interval)

    async def _watch_poll_task(self) -> None:
        interval = max(60, int(getattr(self.agent, "POLL_SECONDS", 180)))
        backoff = 2
        while not self._draining:
            task = self._poll_task
            if task is None or task.done():
                if self._draining:
                    break
                if task is not None:
                    try:
                        error = task.exception()
                    except asyncio.CancelledError:
                        error = None
                    self._last_cycle_error = (
                        "Poll task exited unexpectedly: "
                        + (type(error).__name__ + ": " + str(error)[:180]
                           if error is not None else "task ended without an exception")
                    )
                self._poll_restarts += 1
                self._publish_bridge_health("recovering", interval)
                await asyncio.sleep(backoff)
                if self._draining:
                    break
                self._poll_task = asyncio.create_task(
                    self._poll_loop(), name="jarvis-github-bridge"
                )
                backoff = min(60, backoff * 2)
                continue
            now = time.time()
            cycle_reference = self._last_cycle_started or now
            stall_limit = max(300, interval * 2)
            status = "stalled" if (
                self._cycle_in_progress and now - cycle_reference > stall_limit
            ) else (
                "degraded" if self._consecutive_failures else "running"
            )
            self._publish_bridge_health(status, interval)
            await asyncio.sleep(20)

    async def recover_if_needed(self) -> None:
        """Restore only missing bridge tasks; never create a duplicate poller."""
        if self._draining:
            return
        poll_alive = self._poll_task is not None and not self._poll_task.done()
        watchdog_alive = self._watchdog_task is not None and not self._watchdog_task.done()
        if poll_alive and watchdog_alive:
            return
        await self.start()

    def health_status(self) -> dict[str, Any]:
        """Expose component liveness to Jarvis's aggregate health contract."""
        poll_alive = self._poll_task is not None and not self._poll_task.done()
        watchdog_alive = self._watchdog_task is not None and not self._watchdog_task.done()
        interval = max(60, int(getattr(self.agent, "POLL_SECONDS", 180)))
        now = time.time()
        cycle_age = (
            max(0, now - self._last_cycle_started)
            if self._last_cycle_started is not None else None
        )
        stalled = (
            self._cycle_in_progress and cycle_age is not None
            and cycle_age > max(300, interval * 2)
        )
        if self._draining:
            status = "stopping"
        elif not poll_alive or not watchdog_alive:
            status = "degraded"
        elif stalled:
            status = "degraded"
        elif self._consecutive_failures or self._health_publish_error:
            status = "degraded"
        else:
            status = "healthy"
        return {
            "status": status,
            "poll_task_alive": poll_alive,
            "watchdog_task_alive": watchdog_alive,
            "cycle_age_seconds": round(cycle_age, 1) if cycle_age is not None else None,
            "consecutive_failures": self._consecutive_failures,
            "poll_task_restarts": self._poll_restarts,
            "last_error": self._last_cycle_error,
            "health_publish_error": self._health_publish_error,
        }

    async def drain(self, timeout: float = 120) -> bool:
        self._draining = True
        self.agent._AGENT_DRAINING.set()
        deadline = asyncio.get_running_loop().time() + max(0, float(timeout))
        # One final cycle reaps completed futures and disables new dispatch.
        try:
            await self._cycle_once()
        except Exception:
            pass
        while asyncio.get_running_loop().time() < deadline:
            with self.agent._REQUEST_FUTURES_LOCK:
                active = any(not future.done() for future in self.agent._REQUEST_FUTURES.values())
            if not active:
                try:
                    await self._cycle_once()
                except Exception:
                    pass
                return True
            await asyncio.sleep(2)
        with self.agent._REQUEST_FUTURES_LOCK:
            return not any(not future.done() for future in self.agent._REQUEST_FUTURES.values())

    async def stop(self) -> None:
        self._draining = True
        self.agent._AGENT_DRAINING.set()
        if self._watchdog_task is not None:
            self._watchdog_task.cancel()
            await asyncio.gather(self._watchdog_task, return_exceptions=True)
            self._watchdog_task = None
        if self._poll_task is not None:
            self._poll_task.cancel()
            await asyncio.gather(self._poll_task, return_exceptions=True)
            self._poll_task = None
        try:
            self._write_bridge_health(
                "stopped", max(60, int(getattr(self.agent, "POLL_SECONDS", 180)))
            )
        except Exception:
            pass
        # Jarvis calls stop only after every bridge drain hook has passed.
        # shutdown(wait=True) joins the executor and prevents orphaned request work.
        await asyncio.to_thread(self.agent._REQUEST_EXECUTOR.shutdown, wait=True)
