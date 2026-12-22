"""Executable offline tests for Jarvis-owned component supervision."""
from __future__ import annotations

import asyncio
import json
import tempfile
import threading
import unittest
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import multibot.jarvis_github_bridge as bridge_module
from multibot.jarvis_github_bridge import JarvisGitHubBridge
from multibot.jarvis_runtime import JarvisRuntime, JarvisService, WorkerLifecycle


class FakeAgent:
    POLL_SECONDS = 60
    _AGENT_DRAINING = threading.Event()


class EmptyQueue:
    def recover_orphaned(self):
        return 0


class EmptyWorkers:
    queue = EmptyQueue()


class DummyIngress:
    def health_status(self):
        return {"status": "healthy"}


class HealthyService:
    def health_status(self):
        return {"status": "healthy"}


class DeadService:
    def health_status(self):
        return {"status": "degraded", "task_alive": False}


class JarvisSupervisionTests(unittest.IsolatedAsyncioTestCase):
    async def test_booting_candidate_restores_last_good_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            runtime_file = root / "multibot" / "jarvis_runtime.py"
            agent_file = root / "tools" / "mythveil_agent.py"
            runtime_file.parent.mkdir(parents=True)
            agent_file.parent.mkdir(parents=True)
            runtime_file.write_text("known-good-runtime", encoding="utf-8")
            agent_file.write_text("known-good-agent", encoding="utf-8")
            state_path = Path(directory) / "cache" / "self-update.json"
            with patch.object(bridge_module, "ROOT", root), \
                 patch.object(bridge_module, "AGENT_PATH", agent_file), \
                 patch.object(bridge_module, "RUNTIME_FILES", ("multibot/jarvis_runtime.py",)):
                bridge = JarvisGitHubBridge(agent=FakeAgent(), state_path=state_path)
                fingerprint = "a" * 64
                snapshot_id = bridge._create_last_good_snapshot(fingerprint)
                bridge._write_update_state({
                    "schema_version": 1,
                    "status": "booting",
                    "last_good_snapshot": snapshot_id,
                    "last_good_fingerprint": fingerprint,
                })
                runtime_file.write_text("broken-candidate", encoding="utf-8")
                restored = bridge._verify_boot_candidate("candidate-fingerprint")
                self.assertTrue(restored)
                self.assertEqual(runtime_file.read_text(encoding="utf-8"), "known-good-runtime")
                self.assertEqual(agent_file.read_text(encoding="utf-8"), "known-good-agent")
                self.assertEqual(bridge._read_update_state()["status"], "rollback_restored")

    async def test_tampered_snapshot_is_rejected_before_any_restore(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repo"
            runtime_file = root / "multibot" / "jarvis_runtime.py"
            agent_file = root / "tools" / "mythveil_agent.py"
            runtime_file.parent.mkdir(parents=True)
            agent_file.parent.mkdir(parents=True)
            runtime_file.write_text("known-good-runtime", encoding="utf-8")
            agent_file.write_text("known-good-agent", encoding="utf-8")
            state_path = Path(directory) / "cache" / "self-update.json"
            with patch.object(bridge_module, "ROOT", root), \
                 patch.object(bridge_module, "AGENT_PATH", agent_file), \
                 patch.object(bridge_module, "RUNTIME_FILES", ("multibot/jarvis_runtime.py",)):
                bridge = JarvisGitHubBridge(agent=FakeAgent(), state_path=state_path)
                snapshot_id = bridge._create_last_good_snapshot("b" * 64)
                snapshot_agent = bridge.snapshot_root / snapshot_id / "tools" / "mythveil_agent.py"
                snapshot_agent.write_text("tampered", encoding="utf-8")
                runtime_file.write_text("candidate-runtime", encoding="utf-8")
                agent_file.write_text("candidate-agent", encoding="utf-8")
                with self.assertRaises(RuntimeError):
                    bridge._restore_last_good_snapshot({
                        "last_good_snapshot": snapshot_id,
                        "last_good_fingerprint": "b" * 64,
                    })
                self.assertEqual(runtime_file.read_text(encoding="utf-8"), "candidate-runtime")
                self.assertEqual(agent_file.read_text(encoding="utf-8"), "candidate-agent")

    async def test_watchdog_restarts_exited_poll_task(self):
        bridge = JarvisGitHubBridge(agent=FakeAgent())
        with tempfile.TemporaryDirectory() as directory:
            bridge.health_path = Path(directory) / "bridge-health.json"
            restarted = asyncio.Event()

            async def replacement_poll():
                restarted.set()
                await asyncio.Event().wait()

            bridge._poll_loop = replacement_poll
            bridge._poll_task = asyncio.create_task(asyncio.sleep(0))
            await bridge._poll_task
            watchdog = asyncio.create_task(bridge._watch_poll_task())
            try:
                await asyncio.wait_for(restarted.wait(), timeout=5)
                self.assertEqual(bridge._poll_restarts, 1)
                health = json.loads(bridge.health_path.read_text(encoding="utf-8"))
                self.assertEqual(health["owner"], "jarvis")
                self.assertEqual(health["component"], "github_bridge")
                self.assertIn(health["status"], {"recovering", "running"})
            finally:
                bridge._draining = True
                watchdog.cancel()
                await asyncio.gather(watchdog, return_exceptions=True)
                if bridge._poll_task and not bridge._poll_task.done():
                    bridge._poll_task.cancel()
                    await asyncio.gather(bridge._poll_task, return_exceptions=True)

    async def test_completed_cycle_does_not_become_stalled_while_idle(self):
        bridge = JarvisGitHubBridge(agent=FakeAgent())
        bridge._last_cycle_started = 1
        bridge._last_cycle_finished = 2
        bridge._cycle_in_progress = False
        bridge._poll_task = asyncio.create_task(asyncio.Event().wait())
        bridge._watchdog_task = asyncio.create_task(asyncio.Event().wait())
        try:
            status = bridge.health_status()
            self.assertEqual(status["status"], "healthy")
        finally:
            bridge._poll_task.cancel()
            bridge._watchdog_task.cancel()
            await asyncio.gather(
                bridge._poll_task, bridge._watchdog_task, return_exceptions=True
            )

    async def test_start_repairs_missing_watchdog_without_duplicate_poller(self):
        bridge = JarvisGitHubBridge(agent=FakeAgent())
        with tempfile.TemporaryDirectory() as directory:
            bridge.health_path = Path(directory) / "bridge-health.json"
            poller = asyncio.create_task(asyncio.Event().wait())
            bridge._poll_task = poller
            try:
                await bridge.start()
                self.assertIs(bridge._poll_task, poller)
                self.assertIsNotNone(bridge._watchdog_task)
                self.assertFalse(bridge._watchdog_task.done())
            finally:
                bridge._draining = True
                bridge._watchdog_task.cancel()
                poller.cancel()
                await asyncio.gather(
                    bridge._watchdog_task, poller, return_exceptions=True
                )

    async def test_health_file_failure_degrades_bridge_without_killing_poller(self):
        bridge = JarvisGitHubBridge(agent=FakeAgent())
        with tempfile.TemporaryDirectory() as directory:
            blocker = Path(directory) / "not-a-directory"
            blocker.write_text("block", encoding="utf-8")
            bridge.health_path = blocker / "bridge-health.json"
            bridge._poll_task = asyncio.create_task(asyncio.Event().wait())
            bridge._watchdog_task = asyncio.create_task(asyncio.Event().wait())
            try:
                bridge._publish_bridge_health("running", 60)
                self.assertIsNotNone(bridge._health_publish_error)
                self.assertEqual(bridge.health_status()["status"], "degraded")
                self.assertTrue(bridge.health_status()["poll_task_alive"])
            finally:
                bridge._poll_task.cancel()
                bridge._watchdog_task.cancel()
                await asyncio.gather(
                    bridge._poll_task, bridge._watchdog_task, return_exceptions=True
                )

    async def test_bridge_health_detects_missing_watchdog(self):
        bridge = JarvisGitHubBridge(agent=FakeAgent())
        bridge._poll_task = asyncio.create_task(asyncio.Event().wait())
        try:
            status = bridge.health_status()
            self.assertEqual(status["status"], "degraded")
            self.assertTrue(status["poll_task_alive"])
            self.assertFalse(status["watchdog_task_alive"])
        finally:
            bridge._poll_task.cancel()
            await asyncio.gather(bridge._poll_task, return_exceptions=True)

    async def test_jarvis_aggregate_health_degrades_with_required_service(self):
        runtime = JarvisRuntime(EmptyWorkers())
        service = JarvisService(
            runtime, DummyIngress(), background_services=[HealthyService(), DeadService()]
        )
        status, components = service._aggregate_health_status()
        self.assertEqual(status, "degraded")
        self.assertEqual(components["HealthyService"]["status"], "healthy")
        self.assertEqual(components["DeadService"]["status"], "degraded")

    async def test_heartbeat_survives_health_file_write_failure(self):
        service = JarvisService(JarvisRuntime(EmptyWorkers()), DummyIngress())
        service._write_health = lambda status, components=None: (_ for _ in ()).throw(
            OSError("simulated health storage failure")
        )
        heartbeat = asyncio.create_task(service._heartbeat())
        try:
            await asyncio.sleep(0)
            self.assertFalse(heartbeat.done())
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)

    async def test_background_recovery_is_scheduled_without_blocking_heartbeat(self):
        class RecoverableService:
            def __init__(self):
                self.called = asyncio.Event()

            async def recover_if_needed(self):
                self.called.set()

            def health_status(self):
                return {"status": "healthy"}

        recoverable = RecoverableService()
        service = JarvisService(
            JarvisRuntime(EmptyWorkers()), DummyIngress(),
            background_services=[recoverable],
        )
        service._services_ready.set()
        service._schedule_background_recovery()
        self.assertTrue(service._recovery_tasks)
        await asyncio.wait_for(recoverable.called.wait(), timeout=1)
        await asyncio.gather(*list(service._recovery_tasks.values()),
                             return_exceptions=True)

    async def test_jarvis_aggregate_health_is_running_when_all_services_are_healthy(self):
        runtime = JarvisRuntime(EmptyWorkers())
        service = JarvisService(
            runtime, DummyIngress(), background_services=[HealthyService()]
        )
        status, components = service._aggregate_health_status()
        self.assertEqual(status, "running")
        self.assertEqual(components["HealthyService"]["status"], "healthy")

    async def test_bridge_recovery_repairs_only_missing_watchdog(self):
        bridge = JarvisGitHubBridge(agent=FakeAgent())
        with tempfile.TemporaryDirectory() as directory:
            bridge.health_path = Path(directory) / "bridge-health.json"
            poller = asyncio.create_task(asyncio.Event().wait())
            bridge._poll_task = poller
            try:
                await bridge.recover_if_needed()
                self.assertIs(bridge._poll_task, poller)
                self.assertIsNotNone(bridge._watchdog_task)
            finally:
                bridge._draining = True
                bridge._watchdog_task.cancel()
                poller.cancel()
                await asyncio.gather(
                    bridge._watchdog_task, poller, return_exceptions=True
                )

    async def test_unhealthy_candidate_is_not_marked_healthy(self):
        class CandidateService:
            def __init__(self):
                self.marked_healthy = False

            def health_status(self):
                return {"status": "degraded"}

            def mark_healthy(self):
                self.marked_healthy = True

        candidate = CandidateService()
        service = JarvisService(
            JarvisRuntime(EmptyWorkers()), DummyIngress(),
            background_services=[candidate],
        )
        with self.assertRaisesRegex(RuntimeError, "refusing healthy confirmation"):
            service._confirm_candidate_healthy()
        self.assertFalse(candidate.marked_healthy)

    async def test_healthy_candidate_is_confirmed_only_after_all_probes_pass(self):
        class CandidateService:
            def __init__(self):
                self.marked_healthy = False

            def health_status(self):
                return {"status": "healthy"}

            def mark_healthy(self):
                self.marked_healthy = True

        candidate = CandidateService()
        service = JarvisService(
            JarvisRuntime(EmptyWorkers()), DummyIngress(),
            background_services=[candidate],
        )
        service._confirm_candidate_healthy()
        self.assertTrue(candidate.marked_healthy)

    async def test_jarvis_aggregate_health_requires_live_telegram_ingress(self):
        class MissingIngress:
            pass

        runtime = JarvisRuntime(EmptyWorkers())
        service = JarvisService(runtime, MissingIngress())
        status, components = service._aggregate_health_status()
        self.assertEqual(status, "degraded")
        self.assertEqual(components["telegram_ingress"]["status"], "unknown")


if __name__ == "__main__":
    unittest.main(verbosity=2)
