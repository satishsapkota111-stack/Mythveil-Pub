"""Host Admin and Creator Telegram Applications inside the single Jarvis process.

The applications retain their own bot tokens, update handlers, permissions and
persistent data, but they no longer need independent Python processes. Their
lightweight polling remains available so Telegram commands can wake work after
an idle period. Long-running production work continues in each application's
existing tracked asyncio tasks and is drained by Jarvis before its four-hour
maintenance restart.
"""
from __future__ import annotations

import hashlib
import importlib.util
import os
import re
import sys
import asyncio
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]


def _read_token(path: str | Path) -> str:
    target = Path(path).expanduser()
    if target.is_symlink() or not target.is_file():
        raise FileNotFoundError("Telegram token file is missing or unsafe.")
    token = target.read_text(encoding="utf-8").strip()
    if not token or len(token) > 512:
        raise ValueError("Telegram token file is empty or malformed.")
    return token


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError("Could not load Telegram application module.")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(name, None)
        raise
    return module


def build_applications(creator_specs: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Build each existing bot Application with local tokens; never returns token data."""
    admin_path = ROOT / "admin" / "legacy_admin" / "admin_bot.py"
    admin_module = _load_module("mythveil_jarvis_admin", admin_path)
    admin_token = _read_token(admin_module.TOKEN_FILE)
    applications = {"admin": admin_module.build_application(token=admin_token)}
    token_fingerprints = {hashlib.sha256(admin_token.encode()).hexdigest()}

    for spec in creator_specs or []:
        if not isinstance(spec, dict):
            raise ValueError("Creator runtime specification must be an object.")
        creator_id = str(spec.get("creator_id") or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", creator_id):
            raise ValueError("Creator runtime identity is invalid.")
        base = str(spec.get("base") or "").strip()
        token_file = str(spec.get("token_file") or "").strip()
        if not base or not token_file:
            raise ValueError("Creator base and token file are required.")
        token = _read_token(token_file)
        fingerprint = hashlib.sha256(token.encode()).hexdigest()
        if fingerprint in token_fingerprints:
            raise ValueError("Duplicate Telegram bot token detected; refusing a second poller.")
        token_fingerprints.add(fingerprint)

        env_keys = ("MYTHVEIL_CREATOR_ID", "MYTHVEIL_BASE", "MYTHVEIL_BOT_TOKEN_FILE")
        previous = {key: os.environ.get(key) for key in env_keys}
        try:
            os.environ["MYTHVEIL_CREATOR_ID"] = creator_id
            os.environ["MYTHVEIL_BASE"] = base
            os.environ["MYTHVEIL_BOT_TOKEN_FILE"] = token_file
            module = _load_module("mythveil_jarvis_creator_" + creator_id, ROOT / "creator" / "bot.py")
            applications["creator:" + creator_id] = module.build_application(token=token)
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
    return applications


class TelegramApplicationHost:
    """Run all Admin/Creator Application pollers on Jarvis's one asyncio loop."""

    def __init__(self, applications: dict[str, Any], *,
                 creator_specs: list[dict[str, str]] | None = None,
                 registry_provider=None):
        if "admin" not in applications:
            raise ValueError("Jarvis requires exactly one Admin application.")
        self.applications = dict(applications)
        self.initialized: list[str] = []
        self.polling: list[str] = []
        self.started: list[str] = []
        self.post_stopped: set[str] = set()
        self.active_tasks: dict[str, set] = {
            identity: set() for identity in self.applications
        }
        self.dispatch_tasks: dict[str, set] = {}
        self.workers = None
        self._accepting_updates = True
        self.creator_specs = self._creator_registry_signature(creator_specs or [])
        self.registry_provider = registry_provider
        self.restart_callback = None
        self._registry_watch_task = None

    @staticmethod
    def _creator_registry_signature(specs: list[dict[str, str]]) -> dict[str, tuple[str, str, str]]:
        signature = {}
        for item in specs:
            token_path = Path(str(item["token_file"])).expanduser()
            try:
                if token_path.is_symlink() or not token_path.is_file():
                    token_digest = "invalid"
                else:
                    token_digest = hashlib.sha256(token_path.read_bytes()).hexdigest()
            except OSError:
                token_digest = "unavailable"
            signature["creator:" + str(item["creator_id"])] = (
                str(item["base"]), str(item["token_file"]), token_digest
            )
        return signature

    def set_restart_callback(self, callback) -> None:
        self.restart_callback = callback

    async def _check_creator_registry_once(self) -> bool:
        if self.registry_provider is None:
            return False
        specs = await asyncio.to_thread(self.registry_provider)
        desired = self._creator_registry_signature(specs)
        if desired == self.creator_specs:
            return False
        if self.restart_callback is not None:
            self.restart_callback()
        return True

    async def _watch_creator_registry(self) -> None:
        while True:
            await asyncio.sleep(60)
            try:
                if await self._check_creator_registry_once():
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print("Jarvis Creator registry check deferred:",
                      type(exc).__name__, str(exc)[:180], flush=True)

    def _start_registry_watch(self) -> None:
        if (self.registry_provider is not None and self.restart_callback is not None
                and (self._registry_watch_task is None or self._registry_watch_task.done())):
            self._registry_watch_task = asyncio.create_task(
                self._watch_creator_registry(), name="jarvis-creator-registry-watch"
            )

    async def _resume_after_deferred_drain(self) -> None:
        self._accepting_updates = True
        for identity, app in self.applications.items():
            if identity in self.initialized and identity in self.post_stopped:
                if app.post_init is not None:
                    await app.post_init(app)
                self.post_stopped.discard(identity)
            if identity in self.initialized and identity not in self.polling:
                await app.updater.start_polling(
                    poll_interval=2, timeout=30, bootstrap_retries=-1
                )
                self.polling.append(identity)
        self._start_registry_watch()

    def bind_durable_workers(self, queue: Any, workers: Any, update_decoder=None) -> dict[str, Any]:
        """Persist updates at the poller queue boundary before PTB acknowledges them.

        PTB's normal update consumer remains running, but its process_update call
        becomes a no-op because the durable Jarvis worker owns dispatch. This
        avoids the in-memory gap between Telegram polling and SQLite persistence.
        """
        if self.workers is not None:
            raise RuntimeError("Durable workers are already bound to this Telegram host.")
        if update_decoder is None:
            from telegram import Update
            update_decoder = Update.de_json
        adapters = {}
        for identity, app in self.applications.items():
            original_process_update = app.process_update
            update_queue = app.update_queue

            async def durable_put(update, key=identity):
                payload = update.to_dict()
                if not isinstance(payload, dict):
                    raise ValueError("Telegram update serialization failed.")
                # Persist before returning to PTB's fetcher. Do not enqueue the
                # same update into PTB's in-memory queue: Jarvis owns dispatch.
                queue.enqueue(key, payload)
                workers.wake(key)

            update_queue.put = durable_put

            async def factory(worker_identity, bound_app=app,
                              process_update=original_process_update):
                async def handle(task):
                    update = update_decoder(task.payload, bound_app.bot)
                    if update is None:
                        raise ValueError("Queued Telegram update could not be reconstructed.")
                    spawned = self.dispatch_tasks.setdefault(worker_identity, set())
                    try:
                        await process_update(update)
                        # PTB handlers wrapped by background_handler return after
                        # scheduling app.create_task work. Keep the durable queue
                        # lease until those tasks (including nested tasks) finish.
                        while spawned:
                            batch = list(spawned)
                            results = await asyncio.gather(*batch, return_exceptions=True)
                            spawned.difference_update(batch)
                            failures = [item for item in results if isinstance(item, BaseException)]
                            if failures:
                                raise failures[0]
                        # PTB normally persists ConversationHandler/user/chat
                        # state in its update-fetcher after process_update. Here
                        # dispatch runs in Jarvis's durable worker, so perform
                        # the same persistence step before acknowledging SQLite.
                        persist = getattr(bound_app, "update_persistence", None)
                        if callable(persist):
                            await persist()
                    finally:
                        self.dispatch_tasks.pop(worker_identity, None)
                return handle

            adapters[identity] = factory
        self.workers = workers
        return adapters

    def _track_application_tasks(self, identity: str, app: Any) -> None:
        original = app.create_task
        if getattr(app, "_mythveil_task_tracking", False):
            return

        def tracked(coroutine, update=None, name=None):
            task = original(coroutine, update=update, name=name)
            self.active_tasks[identity].add(task)
            dispatch = self.dispatch_tasks.get(identity)
            if dispatch is not None:
                dispatch.add(task)
            task.add_done_callback(self.active_tasks[identity].discard)
            return task

        try:
            app.create_task = tracked
            app._mythveil_task_tracking = True
        except (AttributeError, TypeError):
            # Some PTB builds expose a read-only Application object. The
            # standard background_handler registry remains a safe fallback.
            return

    async def start(self) -> None:
        try:
            for identity, app in self.applications.items():
                await app.initialize()
                self.initialized.append(identity)
                self._track_application_tasks(identity, app)
                if app.post_init is not None:
                    await app.post_init(app)
                if app.updater is None:
                    raise RuntimeError("Telegram Application has no Updater: " + identity)
                # Start PTB's update consumer before Telegram polling can
                # deliver work to the durable worker.
                await app.start()
                self.started.append(identity)
                await app.updater.start_polling(
                    poll_interval=2, timeout=30, bootstrap_retries=-1
                )
                self.polling.append(identity)
            self._start_registry_watch()
        except Exception:
            await self.stop()
            raise

    @staticmethod
    def _owned_background_tasks(app: Any) -> set:
        """Collect named post-init and directly-created application tasks."""
        tasks = set()
        for value in app.bot_data.values():
            if isinstance(value, asyncio.Task):
                tasks.add(value)
            elif isinstance(value, (set, list, tuple)):
                tasks.update(item for item in value if isinstance(item, asyncio.Task))
        return {task for task in tasks if not task.done()}

    def _has_background_work(self) -> bool:
        return any(
            self._owned_background_tasks(app)
            or bool(app.bot_data.get("_mythveil_background_tasks"))
            for app in self.applications.values()
        )

    async def drain(self, timeout: float = 120) -> bool:
        self._accepting_updates = False
        if self._registry_watch_task is not None:
            self._registry_watch_task.cancel()
            await asyncio.gather(self._registry_watch_task, return_exceptions=True)
            self._registry_watch_task = None
        # Stop network polling first, then pause recurring post-init loops.
        # These loops are lifecycle services, not production jobs; they must not
        # keep the four-hour restart permanently blocked.
        for identity in reversed(self.polling[:]):
            app = self.applications[identity]
            if app.updater is not None:
                await app.updater.stop()
            self.polling.remove(identity)
        for identity in reversed(self.initialized[:]):
            app = self.applications[identity]
            if identity not in self.post_stopped and app.post_stop is not None:
                await app.post_stop(app)
                self.post_stopped.add(identity)
        if self.workers is not None and not await self.workers.drain(timeout=timeout):
            await self._resume_after_deferred_drain()
            return False
        deadline = time.monotonic() + max(0, float(timeout))
        while time.monotonic() < deadline:
            active = any(bool(tasks) for tasks in self.active_tasks.values())
            background = self._has_background_work()
            if not active and not background:
                return True
            await asyncio.sleep(1)
        drained = not any(bool(tasks) for tasks in self.active_tasks.values()) and not self._has_background_work()
        if not drained:
            # A long task may outlive this maintenance window. Re-enable the
            # lightweight Telegram pollers while Jarvis defers its restart.
            await self._resume_after_deferred_drain()
        return drained

    async def stop(self) -> None:
        for identity in reversed(self.initialized[:]):
            app = self.applications[identity]
            try:
                if identity in self.polling and app.updater is not None:
                    await app.updater.stop()
                    self.polling.remove(identity)
                if identity in self.started:
                    await app.stop()
                    self.started.remove(identity)
                    if app.post_stop is not None and identity not in self.post_stopped:
                        await app.post_stop(app)
                        self.post_stopped.add(identity)
            finally:
                await app.shutdown()
                self.initialized.remove(identity)


def registered_creator_specs() -> list[dict[str, str]]:
    """Read the existing Supervisor registry without launching child processes."""
    multibot_dir = str(ROOT / "multibot")
    if multibot_dir not in sys.path:
        sys.path.insert(0, multibot_dir)
    import supervisor
    mode, wanted, errors = supervisor.desired()
    if errors:
        # Do not silently omit a registered identity during a process migration.
        raise RuntimeError(
            "Creator registry validation failed for identities: "
            + ", ".join(sorted(errors)[:20])
        )
    return [
        {
            "creator_id": creator_id,
            "base": spec["base"],
            "token_file": spec["token"],
        }
        for creator_id, spec in sorted(wanted.items())
    ]


def build_registered_host() -> "TelegramApplicationHost":
    """Build the Admin and all currently eligible Creator clients from local files."""
    specs = registered_creator_specs()
    return TelegramApplicationHost(
        build_applications(specs),
        creator_specs=specs,
        registry_provider=registered_creator_specs,
    )
