"""Jarvis-owned runtime lifecycle and durable task coordination.

The Jarvis process is the only process with a four-hour maintenance deadline.
Admin and Creator clients are independently activated workers; they sleep only
when their durable queue is empty and no handler is active. This module is
framework-neutral so Telegram adapters can be migrated without changing the
queue or lifecycle guarantees.
"""
from __future__ import annotations

import asyncio
import fcntl
import json
import os
import sqlite3
import tempfile
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable, Any

DEFAULT_DB = Path.home() / ".cache" / "mythveil-jarvis" / "runtime.sqlite3"
JARVIS_MAX_RUNTIME_SECONDS = 4 * 60 * 60
JARVIS_RESTART_GRACE_SECONDS = 120
JARVIS_ROTATION_SLEEP_SECONDS = 20
WORKER_IDLE_SECONDS = 15 * 60
POLL_SECONDS = 2


@dataclass(frozen=True)
class Task:
    task_id: str
    identity: str
    payload: dict[str, Any]
    state: str
    attempts: int


class DurableTaskQueue:
    """SQLite-backed queue; a sleeping worker never owns or loses queued work."""

    def __init__(self, path: Path | str = DEFAULT_DB):
        self.path = Path(path)

    def connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(str(self.path), timeout=15)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("""
            CREATE TABLE IF NOT EXISTS jarvis_tasks (
              task_id TEXT PRIMARY KEY, identity TEXT NOT NULL,
              payload_json TEXT NOT NULL, state TEXT NOT NULL,
              attempts INTEGER NOT NULL DEFAULT 0,
              created_at REAL NOT NULL, updated_at REAL NOT NULL,
              lease_owner TEXT, last_error TEXT
            )
        """)
        columns = {row["name"] for row in db.execute("PRAGMA table_info(jarvis_tasks)")}
        if "idempotency_key" not in columns:
            db.execute("ALTER TABLE jarvis_tasks ADD COLUMN idempotency_key TEXT")
        if "available_at" not in columns:
            db.execute("ALTER TABLE jarvis_tasks ADD COLUMN available_at REAL NOT NULL DEFAULT 0")
        db.execute("CREATE INDEX IF NOT EXISTS idx_jarvis_tasks_ready ON jarvis_tasks(identity,state,created_at)")
        db.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_jarvis_tasks_idempotency "
            "ON jarvis_tasks(identity,idempotency_key) WHERE idempotency_key IS NOT NULL"
        )
        return db

    def enqueue(self, identity: str, payload: dict[str, Any]) -> str:
        identity = str(identity or "").strip()
        if not identity or len(identity) > 160 or not isinstance(payload, dict):
            raise ValueError("A valid worker identity and object payload are required.")
        task_id, now = uuid.uuid4().hex, time.time()
        encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        update_id = payload.get("update_id")
        idempotency_key = (
            "telegram:" + str(update_id)
            if isinstance(update_id, (int, str)) and str(update_id).strip()
            else None
        )
        with self.connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO jarvis_tasks("
                "task_id,identity,payload_json,state,created_at,updated_at,idempotency_key"
                ") VALUES(?,?,?,'queued',?,?,?)",
                (task_id, identity, encoded, now, now, idempotency_key),
            )
            if idempotency_key is not None:
                existing = db.execute(
                    "SELECT task_id FROM jarvis_tasks WHERE identity=? AND idempotency_key=?",
                    (identity, idempotency_key),
                ).fetchone()
                if existing is not None:
                    return str(existing["task_id"])
        return task_id

    def claim(self, identity: str, owner: str) -> Task | None:
        now = time.time()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT * FROM jarvis_tasks WHERE identity=? AND state='queued' "
                "AND available_at<=? ORDER BY created_at LIMIT 1",
                (identity, now),
            ).fetchone()
            if row is None:
                db.commit()
                return None
            changed = db.execute(
                "UPDATE jarvis_tasks SET state='running',attempts=attempts+1,lease_owner=?,updated_at=? WHERE task_id=? AND state='queued'",
                (owner, now, row["task_id"]),
            ).rowcount
            db.commit()
            if not changed:
                return None
        return Task(row["task_id"], row["identity"], json.loads(row["payload_json"]), "running", row["attempts"] + 1)

    def finish(self, task_id: str, owner: str) -> None:
        with self.connect() as db:
            changed = db.execute(
                "UPDATE jarvis_tasks SET state='done',lease_owner=NULL,updated_at=? WHERE task_id=? AND state='running' AND lease_owner=?",
                (time.time(), task_id, owner),
            ).rowcount
            if changed != 1:
                raise RuntimeError("Task lease was lost; refusing to mark work complete.")

    def requeue(self, task_id: str, owner: str, error: str = "",
                delay_seconds: float = 0) -> None:
        safe_error = " ".join(str(error).split())[:300]
        now = time.time()
        available_at = now + max(0, min(float(delay_seconds), 3600))
        with self.connect() as db:
            db.execute(
                "UPDATE jarvis_tasks SET state='queued',lease_owner=NULL,last_error=?,"
                "updated_at=?,available_at=? WHERE task_id=? AND state='running' AND lease_owner=?",
                (safe_error, now, available_at, task_id, owner),
            )

    def has_pending(self, identity: str) -> bool:
        with self.connect() as db:
            return db.execute(
                "SELECT 1 FROM jarvis_tasks WHERE identity=? AND state IN ('queued','running') LIMIT 1",
                (identity,),
            ).fetchone() is not None

    def recover_orphaned(self) -> int:
        with self.connect() as db:
            result = db.execute(
                "UPDATE jarvis_tasks SET state='queued',lease_owner=NULL,updated_at=? WHERE state='running'",
                (time.time(),),
            )
            return result.rowcount

    def pending_identities(self) -> list[str]:
        with self.connect() as db:
            return [
                str(row["identity"])
                for row in db.execute(
                    "SELECT DISTINCT identity FROM jarvis_tasks "
                    "WHERE state IN ('queued','running') ORDER BY identity"
                )
            ]

    def counts(self) -> dict[str, int]:
        with self.connect() as db:
            return {row["state"]: row["n"] for row in db.execute(
                "SELECT state,COUNT(*) AS n FROM jarvis_tasks GROUP BY state"
            )}


WorkerHandler = Callable[[Task], Awaitable[None]]
WorkerFactory = Callable[[str], Awaitable[WorkerHandler]]


class TelegramCommandIngress:
    """Keep lightweight per-token polling inside Jarvis; never in worker processes.

    Each client must own exactly one Telegram token/poller and expose async
    start(on_update) and stop(). Business handlers are queued for on-demand
    workers, so sleeping workers never prevent /start or other commands arriving.
    """

    def __init__(self, clients: dict[str, Any], queue: DurableTaskQueue,
                 workers: "WorkerLifecycle"):
        self.clients = clients
        self.queue = queue
        self.workers = workers
        self.started: list[str] = []

    async def _dispatch(self, identity: str, update: dict[str, Any]) -> None:
        if not isinstance(update, dict):
            raise ValueError("Telegram update must be a structured object.")
        self.queue.enqueue(identity, update)
        self.workers.wake(identity)

    async def start(self) -> None:
        for identity, client in self.clients.items():
            if identity not in self.workers.adapters:
                raise ValueError("Telegram client has no matching Jarvis worker.")
            await client.start(lambda update, key=identity: self._dispatch(key, update))
            self.started.append(identity)

    async def stop(self) -> None:
        for identity in reversed(self.started):
            try:
                await self.clients[identity].stop()
            finally:
                self.started.remove(identity)


class WorkerLifecycle:
    """Runs one Telegram client adapter per identity inside Jarvis's event loop."""

    def __init__(self, queue: DurableTaskQueue, adapters: dict[str, WorkerFactory],
                 idle_seconds: int = WORKER_IDLE_SECONDS):
        self.queue = queue
        self.adapters = adapters
        self.idle_seconds = max(1, int(idle_seconds))
        self._tasks: dict[str, asyncio.Task] = {}
        self._wake: dict[str, asyncio.Event] = {}
        self._active: dict[str, int] = {}
        self._closing = False

    def wake(self, identity: str) -> None:
        if identity not in self.adapters:
            raise KeyError("Unknown Jarvis-managed worker identity.")
        event = self._wake.setdefault(identity, asyncio.Event())
        event.set()
        task = self._tasks.get(identity)
        if task is None or task.done():
            self._tasks[identity] = asyncio.create_task(self._run_identity(identity))

    def resume_pending(self) -> list[str]:
        """Wake every identity with durable queued work after a Jarvis restart."""
        resumed = []
        pending = set(self.queue.pending_identities())
        unknown = sorted(pending - set(self.adapters))
        if unknown:
            print("Jarvis has durable tasks for identities not in the active registry; "
                  "holding maintenance rather than discarding them: "
                  + ", ".join(unknown[:12]), flush=True)
        for identity in sorted(pending & set(self.adapters)):
            self.wake(identity)
            resumed.append(identity)
        return resumed

    async def _run_identity(self, identity: str) -> None:
        owner = str(os.getpid()) + ":" + identity
        handler = await self.adapters[identity](identity)
        idle_since = time.monotonic()
        while not self._closing:
            task = self.queue.claim(identity, owner)
            if task is not None:
                self._active[identity] = self._active.get(identity, 0) + 1
                try:
                    await handler(task)
                    self.queue.finish(task.task_id, owner)
                except asyncio.CancelledError:
                    self.queue.requeue(task.task_id, owner, "Jarvis shutdown requested; task will resume.")
                    raise
                except Exception as exc:
                    delay = min(60, 2 ** min(task.attempts, 6))
                    self.queue.requeue(
                        task.task_id, owner,
                        type(exc).__name__ + ": " + str(exc),
                        delay_seconds=delay,
                    )
                    # A delayed failure stays durable but does not block later
                    # commands for this identity or spin the phone CPU.
                finally:
                    self._active[identity] = max(0, self._active.get(identity, 1) - 1)
                idle_since = time.monotonic()
                continue
            if not self.queue.has_pending(identity) and time.monotonic() - idle_since >= self.idle_seconds:
                return
            event = self._wake.setdefault(identity, asyncio.Event())
            event.clear()
            try:
                await asyncio.wait_for(event.wait(), timeout=POLL_SECONDS)
            except asyncio.TimeoutError:
                pass

    async def drain(self, timeout: float = JARVIS_RESTART_GRACE_SECONDS) -> bool:
        deadline = time.monotonic() + max(0, timeout)
        while time.monotonic() < deadline:
            active = any(self._active.values())
            pending_identities = set(self.queue.pending_identities())
            unknown = pending_identities - set(self.adapters)
            pending = bool(pending_identities)
            if unknown:
                # Do not declare a safe restart while durable work has lost its
                # registered identity adapter. Preserve it for owner recovery.
                await asyncio.sleep(POLL_SECONDS)
                continue
            if not active and not pending:
                return True
            for identity in pending_identities:
                self.wake(identity)
            await asyncio.sleep(POLL_SECONDS)
        return not any(self._active.values()) and not self.queue.pending_identities()

    async def close(self) -> None:
        self._closing = True
        for task in list(self._tasks.values()):
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks.values(), return_exceptions=True)


class JarvisRuntime:
    """Central scheduler; four-hour restart applies to Jarvis, never each worker."""

    def __init__(self, workers: WorkerLifecycle, started_at: float | None = None,
                 drain_hooks: list[Callable[[], Awaitable[bool]]] | None = None):
        self.workers = workers
        self.started_at = time.monotonic() if started_at is None else float(started_at)
        self.drain_hooks = list(drain_hooks or [])
        self.restart_requested = asyncio.Event()

    def request_restart(self) -> None:
        self.restart_requested.set()

    async def run(self, command_listener: Callable[[], Awaitable[None]]) -> str:
        listener = asyncio.create_task(command_listener())
        deadline = self.started_at + JARVIS_MAX_RUNTIME_SECONDS
        try:
            while True:
                if listener.done():
                    error = listener.exception()
                    if error is not None:
                        raise error
                    raise RuntimeError("Jarvis command listener stopped unexpectedly.")
                if not self.restart_requested.is_set():
                    remaining = deadline - time.monotonic()
                    if remaining > 0:
                        await asyncio.sleep(min(remaining, 5))
                        continue
                drained = await self.workers.drain()
                if drained:
                    for hook in self.drain_hooks:
                        try:
                            if not await hook():
                                drained = False
                                break
                        except Exception:
                            drained = False
                            break
                if drained:
                    return "restart_safe"
                # Never cancel active production work to satisfy the timer.
                # Extend Jarvis's maintenance window and retry after a safe interval.
                deadline = time.monotonic() + JARVIS_RESTART_GRACE_SECONDS
                self.restart_requested.clear()
        finally:
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)
            await self.workers.close()



class JarvisService:
    """Bind ingress, workers, and the Jarvis-only maintenance/restart cycle."""

    def __init__(self, runtime: JarvisRuntime, ingress: Any,
                 lock_path: Path | str | None = None,
                 health_path: Path | str | None = None,
                 background_services: list[Any] | None = None):
        self.runtime = runtime
        self.ingress = ingress
        self.background_services = list(background_services or [])
        if callable(getattr(ingress, "drain", None)):
            self.runtime.drain_hooks.append(ingress.drain)
        for service in self.background_services:
            if callable(getattr(service, "drain", None)):
                self.runtime.drain_hooks.append(service.drain)
        self.lock_path = Path(lock_path) if lock_path else (
            Path.home() / ".cache" / "mythveil-jarvis" / "runtime.lock"
        )
        self.health_path = Path(health_path) if health_path else (
            Path.home() / ".cache" / "mythveil-jarvis" / "runtime-health.json"
        )
        self._lock_handle = None
        self._services_ready = asyncio.Event()
        self._recovery_tasks: dict[str, asyncio.Task] = {}
        self._recovery_failures: dict[str, int] = {}
        self._recovery_retry_at: dict[str, float] = {}

    def _write_health(self, status: str,
                      components: dict[str, dict[str, Any]] | None = None) -> None:
        self.health_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "schema_version": 1,
            "pid": os.getpid(),
            "status": status,
            "components": components or {},
            "updated_at": time.time(),
            "restart_interval_seconds": JARVIS_MAX_RUNTIME_SECONDS,
            "restart_sleep_seconds": JARVIS_ROTATION_SLEEP_SECONDS,
        }
        descriptor, temporary = tempfile.mkstemp(
            prefix="runtime-health-", suffix=".tmp", dir=str(self.health_path.parent)
        )
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, sort_keys=True)
                handle.write("\n")
            os.chmod(temporary, 0o600)
            os.replace(temporary, self.health_path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def _component_health(self) -> dict[str, dict[str, Any]]:
        components: dict[str, dict[str, Any]] = {}
        ingress_probe = getattr(self.ingress, "health_status", None)
        if callable(ingress_probe):
            try:
                result = ingress_probe()
                if not isinstance(result, dict):
                    raise TypeError("ingress health_status() must return a dictionary")
                components["telegram_ingress"] = result
            except Exception as exc:
                components["telegram_ingress"] = {
                    "status": "degraded",
                    "error": type(exc).__name__ + ": " + str(exc)[:180],
                }
        else:
            components["telegram_ingress"] = {
                "status": "unknown",
                "error": "Required Telegram ingress exposes no health_status() probe.",
            }
        for index, service in enumerate(self.background_services):
            name = (
                "github_bridge" if service.__class__.__name__ == "JarvisGitHubBridge"
                else "operations_monitor" if service.__class__.__name__ == "JarvisOperationsService"
                else service.__class__.__name__ or "background_service_" + str(index)
            )
            try:
                probe = getattr(service, "health_status", None)
                if callable(probe):
                    result = probe()
                    if not isinstance(result, dict):
                        raise TypeError("health_status() must return a dictionary")
                    components[name] = result
                    continue
                task = getattr(service, "task", None)
                if isinstance(task, asyncio.Task):
                    components[name] = {
                        "status": "healthy" if not task.done() else "degraded",
                        "task_alive": not task.done(),
                    }
                else:
                    components[name] = {"status": "unknown"}
            except Exception as exc:
                components[name] = {
                    "status": "degraded",
                    "error": type(exc).__name__ + ": " + str(exc)[:180],
                }
        return components

    def _aggregate_health_status(self) -> tuple[str, dict[str, dict[str, Any]]]:
        components = self._component_health()
        status = (
            "running"
            if all(item.get("status") == "healthy" for item in components.values())
            else "degraded"
        )
        return status, components

    def _confirm_candidate_healthy(self) -> None:
        """Do not bless an update until every required component probe passes."""
        status, components = self._aggregate_health_status()
        if status != "running":
            failed = [
                name + "=" + str(details.get("status", "unknown"))
                for name, details in components.items()
                if details.get("status") != "healthy"
            ]
            raise RuntimeError(
                "Jarvis candidate health probes failed; refusing healthy confirmation: "
                + (", ".join(failed) or "aggregate status=" + status)
            )
        for service in self.background_services:
            confirm = getattr(service, "mark_healthy", None)
            if callable(confirm):
                confirm()

    def _schedule_background_recovery(self) -> None:
        now = time.monotonic()
        for index, service in enumerate(self.background_services):
            recover = getattr(service, "recover_if_needed", None)
            if not callable(recover):
                continue
            name = service.__class__.__name__ + ":" + str(index)
            active = self._recovery_tasks.get(name)
            if active is not None and not active.done():
                continue
            if now < self._recovery_retry_at.get(name, 0):
                continue
            task = asyncio.create_task(recover(), name="jarvis-recover-" + name)
            self._recovery_tasks[name] = task

            def completed(done: asyncio.Task, key=name, label=service.__class__.__name__):
                if self._recovery_tasks.get(key) is done:
                    self._recovery_tasks.pop(key, None)
                try:
                    error = done.exception()
                except asyncio.CancelledError:
                    error = None
                if error is None:
                    self._recovery_failures[key] = 0
                    self._recovery_retry_at[key] = 0
                    return
                failures = self._recovery_failures.get(key, 0) + 1
                self._recovery_failures[key] = failures
                delay = min(300, 2 ** min(failures, 8))
                self._recovery_retry_at[key] = time.monotonic() + delay
                print("Jarvis component recovery deferred:",
                      label, type(error).__name__, str(error)[:200],
                      "retry_in_seconds=" + str(delay), flush=True)

            task.add_done_callback(completed)

    async def _heartbeat(self) -> None:
        while True:
            if self._services_ready.is_set():
                self._schedule_background_recovery()
            status, components = self._aggregate_health_status()
            try:
                self._write_health(status, components)
            except Exception as exc:
                print("Jarvis runtime heartbeat publication failed:",
                      type(exc).__name__, str(exc)[:200], flush=True)
            await asyncio.sleep(20)

    def _acquire_singleton(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = open(self.lock_path, "a+")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.close()
            raise RuntimeError("A Jarvis runtime already owns the singleton lock.")
        handle.seek(0)
        handle.truncate()
        handle.write(str(os.getpid()))
        handle.flush()
        self._lock_handle = handle

    def _release_singleton(self) -> None:
        if self._lock_handle is not None:
            fcntl.flock(self._lock_handle.fileno(), fcntl.LOCK_UN)
            self._lock_handle.close()
            self._lock_handle = None

    async def run(self) -> str:
        async def keep_ingress_alive() -> None:
            await self.ingress.start()
            for service in self.background_services:
                await service.start()
            # Telegram Applications and Jarvis-owned services must be ready
            # before queued updates are reconstructed and dispatched.
            self.runtime.workers.resume_pending()
            # A source update is accepted only after ingress, every Jarvis-owned
            # background service, and durable workers have all started. This
            # closes the update transaction on the next healthy process boot.
            self._confirm_candidate_healthy()
            self._services_ready.set()
            # The runtime owns this task and cancels it only after a safe drain.
            await asyncio.Event().wait()

        self._acquire_singleton()
        heartbeat = asyncio.create_task(self._heartbeat())
        try:
            self._write_health("starting")
            # A prior Jarvis process may have exited between task claim and
            # completion. The singleton lock proves no other owner is live.
            self.runtime.workers.queue.recover_orphaned()
            return await self.runtime.run(keep_ingress_alive)
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            try:
                self._write_health("stopped")
            finally:
                self._services_ready.clear()
                if self._recovery_tasks:
                    await asyncio.gather(*list(self._recovery_tasks.values()),
                                         return_exceptions=True)
                try:
                    for service in reversed(self.background_services):
                        await service.stop()
                    await self.ingress.stop()
                finally:
                    self._release_singleton()
