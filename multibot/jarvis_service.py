#!/usr/bin/env python3
"""Single-process Mythveil runtime entrypoint owned by Jarvis."""
from __future__ import annotations

import asyncio
import signal
import sys

try:
    from .jarvis_runtime import (
        DurableTaskQueue, JarvisRuntime, JarvisService, WorkerLifecycle,
    )
    from .jarvis_telegram_host import build_registered_host
    from .jarvis_github_bridge import JarvisGitHubBridge
    from .jarvis_legacy_services import configure_runtime_environment, retire_legacy_gateway_services
except ImportError:
    from jarvis_runtime import (
        DurableTaskQueue, JarvisRuntime, JarvisService, WorkerLifecycle,
    )
    from jarvis_telegram_host import build_registered_host
    from jarvis_github_bridge import JarvisGitHubBridge
    from jarvis_legacy_services import configure_runtime_environment, retire_legacy_gateway_services


class JarvisOperationsService:
    """Run operations monitoring and Admin notifications under Jarvis ownership."""

    def __init__(self, host):
        self.host = host
        self.task = None

    async def start(self) -> None:
        if self.task is not None and not self.task.done():
            return
        admin_module = sys.modules.get("mythveil_jarvis_admin")
        if (admin_module is None
                or not callable(getattr(admin_module, "registration_pending_rows", None))
                or not callable(getattr(admin_module, "registration_mark_notified", None))):
            raise RuntimeError("Jarvis Admin registration adapter is not loaded; operations monitor cannot start.")
        try:
            from .jarvis_notifications import admin_notification_loop
        except ImportError:
            from jarvis_notifications import admin_notification_loop
        self.task = asyncio.create_task(
            admin_notification_loop(self.host.applications["admin"], admin_module),
            name="jarvis-operations-monitor",
        )

    async def stop(self) -> None:
        task, self.task = self.task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def run() -> str:
    try:
        configure_runtime_environment()
    except Exception as exc:
        print("JARVIS_RUNTIME_ENV_DEFERRED", type(exc).__name__, flush=True)
    # Jarvis is the sole service owner. Once direct provider routes are disabled,
    # retire obsolete standalone supervisors and the legacy OmniRoute/Headroom
    # services during Jarvis startup; the helper verifies service identity,
    # stopped state and listener shutdown before deleting the retired provider
    # service definitions, binaries and stored OmniRoute credentials.
    try:
        for result in retire_legacy_gateway_services():
            print("JARVIS_STARTUP_RETIREMENT " + result, flush=True)
    except Exception as exc:
        print("JARVIS_STARTUP_RETIREMENT_DEFERRED", type(exc).__name__,
              str(exc)[:240], flush=True)
    queue = DurableTaskQueue()
    host = build_registered_host()
    # PTB keeps one lightweight poller per registered Telegram identity. Updates
    # are persisted before handler execution and dispatched by on-demand workers.
    workers = WorkerLifecycle(queue, adapters={})
    adapters = host.bind_durable_workers(queue, workers)
    workers.adapters = adapters
    runtime = JarvisRuntime(workers)
    host.set_restart_callback(runtime.request_restart)
    github_bridge = JarvisGitHubBridge(request_restart=runtime.request_restart)
    operations_service = JarvisOperationsService(host)
    service = JarvisService(
        runtime, host, background_services=[github_bridge, operations_service]
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, runtime.request_restart)
        except (NotImplementedError, RuntimeError):
            pass

    result = await service.run()
    print("JARVIS_RUNTIME_EXIT=" + result, flush=True)
    return result


def main() -> int:
    result = asyncio.run(run())
    return 0 if result == "restart_safe" else 1


if __name__ == "__main__":
    raise SystemExit(main())
