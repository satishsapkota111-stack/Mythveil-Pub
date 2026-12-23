#!/usr/bin/env python3
"""Tests that terminal immutable queue entries are skipped before manifest parsing."""
from pathlib import Path
from datetime import datetime, timezone
import json
import os
import subprocess
import sys
import tempfile
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import mythveil_agent as agent


def check_change_id_rollback_is_conflict_safe():
    def git(cwd, *args, env=None):
        result = subprocess.run(["git", *args], cwd=cwd, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, check=False)
        if result.returncode:
            raise AssertionError("git " + repr(args) + ": " + (result.stderr or result.stdout))
        return result.stdout.strip()

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        bare, work = root / "origin.git", root / "work"
        branch = agent.BRANCH
        git(root, "init", "--bare", "--initial-branch=" + branch, str(bare))
        git(root, "clone", str(bare), str(work))
        git(work, "config", "user.name", "Queue rollback test")
        git(work, "config", "user.email", "rollback-test@example.invalid")
        (work / "tools").mkdir()
        (work / "tools" / "README.md").write_text("before\n", encoding="utf-8")
        (work / "README.md").write_text("unrelated-before\n", encoding="utf-8")
        git(work, "add", "tools/README.md", "README.md")
        git(work, "commit", "-m", "test baseline")
        git(work, "push", "-u", "origin", branch)

        (work / "tools" / "README.md").write_text("agent-change\n", encoding="utf-8")
        git(work, "add", "tools/README.md")
        git(work, "commit", "-m", "Mythveil agent: apply conflict-safe approved changes")
        change_id = git(work, "rev-parse", "HEAD")
        git(work, "push", "origin", branch)

        (work / "README.md").write_text("unrelated-after\n", encoding="utf-8")
        git(work, "add", "README.md")
        git(work, "commit", "-m", "unrelated follow-up")
        git(work, "push", "origin", branch)

        def fetch():
            git(work, "fetch", "origin", branch + ":refs/remotes/origin/" + branch)

        with patch.object(agent, "ROOT", work), \
             patch.object(agent, "STATE_DIR", root / "agent-state"), \
             patch.object(agent, "fetch_branch", side_effect=fetch), \
             patch.object(agent, "push_env", return_value=os.environ.copy()):
            code, summary = agent.rollback_change(change_id)
            assert code == 0 and "change_id=" + change_id in summary
            git(work, "fetch", "origin", branch + ":refs/remotes/origin/" + branch)
            git(work, "merge", "--ff-only", "origin/" + branch)
            assert (work / "tools" / "README.md").read_text(encoding="utf-8") == "before\n"
            assert (work / "README.md").read_text(encoding="utf-8") == "unrelated-after\n"

            (work / "tools" / "README.md").write_text("second-agent-change\n", encoding="utf-8")
            git(work, "add", "tools/README.md")
            git(work, "commit", "-m", "Mythveil agent: apply conflict-safe approved changes")
            conflicting_id = git(work, "rev-parse", "HEAD")
            git(work, "push", "origin", branch)
            (work / "tools" / "README.md").write_text("newer-user-change\n", encoding="utf-8")
            git(work, "add", "tools/README.md")
            git(work, "commit", "-m", "later user edit")
            git(work, "push", "origin", branch)
            try:
                agent.rollback_change(conflicting_id)
            except agent.AgentError as exc:
                assert "rollback conflict" in str(exc).lower()
            else:
                raise AssertionError("Rollback overwrote a later edit to an affected file.")
            assert (work / "tools" / "README.md").read_text(encoding="utf-8") == "newer-user-change\n"


def check_remote_fetch_updates_tracking_refs():
    source = Path(agent.__file__).read_text(encoding="utf-8")
    assert 'BRANCH + ":refs/remotes/origin/" + BRANCH' in source
    assert 'branch + ":refs/remotes/origin/" + branch' in source
    print("PASS: Agent polling and isolated validation snapshots both refresh the exact remote-tracking branch.")


def check_bounded_large_manifests_are_accepted():
    request_id = "manifest-size-20261209"
    path = agent.REQUEST_QUEUE + "/" + request_id + ".json"
    compact = (
        '{"schema_version":1,"request_id":"' + request_id
        + '","action":"status"}'
    )
    accepted = compact + (" " * (600 * 1024))
    with patch.object(agent, "run_git", return_value=accepted):
        request = agent.read_request(path)
    assert request["request_id"] == request_id
    oversized = compact + (" " * (agent.MAX_REQUEST_BYTES + 1))
    try:
        with patch.object(agent, "run_git", return_value=oversized):
            agent.read_request(path)
    except agent.AgentError as exc:
        assert "size limit" in str(exc).lower()
    else:
        raise AssertionError("Manifest larger than the configured cap was accepted.")


def check_request_archive_is_excluded_from_source_sync():
    for path in (
        agent.REQUEST,
        agent.REQUEST_QUEUE + "/pending-request-20261210.json",
        "tools/requests/archive/completed-request-20261210.json",
        agent.REPORT,
        agent.REQUEST_REPORTS + "/completed-request-20261210.json",
        "tools/reports/archive/old-report.json",
    ):
        assert agent._is_control_plane_path(path), path
    for path in (
        "tools/mythveil_agent.py",
        "creator/bot.py",
        "manuals/PROJECT_MASTER_MANUAL.md",
    ):
        assert not agent._is_control_plane_path(path), path


def check_terminal_queue_manifest_is_archived_atomically():
    request_id = "archive-request-20261210"

    def git(cwd, *args, env=None):
        result = subprocess.run(
            ["git", *args], cwd=cwd, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, check=False,
        )
        if result.returncode:
            raise AssertionError(result.stderr or result.stdout)
        return result.stdout.strip()

    def exercise(queue_action, existing_archive_action=None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            branch = agent.BRANCH
            git(root, "init", "--initial-branch=" + branch)
            git(root, "config", "user.name", "Queue archive test")
            git(root, "config", "user.email", "queue-test@example.invalid")
            queue_path = root / agent.REQUEST_QUEUE / (request_id + ".json")
            archive_path = root / "tools" / "requests" / "archive" / (request_id + ".json")
            queue_path.parent.mkdir(parents=True)
            archive_path.parent.mkdir(parents=True)
            queue_body = json.dumps({
                "schema_version": 1, "request_id": request_id,
                "action": queue_action,
            }) + "\n"
            queue_path.write_text(queue_body, encoding="utf-8")
            if existing_archive_action:
                archive_body = json.dumps({
                    "schema_version": 1, "request_id": request_id,
                    "action": existing_archive_action,
                }) + "\n"
                archive_path.write_text(archive_body, encoding="utf-8")
            git(root, "add", "-A")
            git(root, "commit", "-m", "queue archive baseline")
            parent = git(root, "rev-parse", "HEAD")
            index = root / "isolated-index"
            env = os.environ.copy()
            env["GIT_INDEX_FILE"] = str(index)

            def isolated(*args):
                try:
                    return git(root, *args, env=env)
                except AssertionError as exc:
                    # Match the Agent's git_isolated contract: missing tree
                    # entries raise AgentError so archival can handle absence.
                    raise agent.AgentError(str(exc)) from exc

            isolated("read-tree", parent)
            source_blob = isolated("rev-parse", parent + ":" + agent.REQUEST_QUEUE + "/" + request_id + ".json")
            moved = agent._stage_terminal_queue_archive(request_id, parent, isolated)
            assert moved is True
            tree = isolated("write-tree")
            commit = isolated("commit-tree", tree, "-p", parent, "-m", "queue archive result")
            paths = set(git(root, "ls-tree", "-r", "--name-only", commit).splitlines())
            assert agent.REQUEST_QUEUE + "/" + request_id + ".json" not in paths
            assert ("tools/requests/archive/" + request_id + ".json") in paths
            if existing_archive_action:
                conflict_path = (
                    "tools/requests/conflicts/" + request_id + "-"
                    + source_blob[:12] + ".json"
                )
                assert conflict_path in paths
                archived = git(root, "show", commit + ":tools/requests/archive/" + request_id + ".json")
                quarantined = git(root, "show", commit + ":" + conflict_path)
                assert json.loads(archived)["action"] == existing_archive_action
                assert json.loads(quarantined)["action"] == queue_action
            else:
                archived = git(root, "show", commit + ":tools/requests/archive/" + request_id + ".json")
                assert json.loads(archived)["action"] == queue_action

    exercise("offline_regression")
    exercise("offline_regression", existing_archive_action="animation_test")
    print("PASS: terminal manifests are moved out of the active queue; duplicate IDs with conflicting payloads are quarantined without overwriting the original archive.")


def check_queue_handles_more_than_500_entries_and_bounds_archive_batches():
    paths = [
        agent.REQUEST_QUEUE + "/queue-item-" + str(index).zfill(4) + "-20261210.json"
        for index in range(600)
    ]
    path_listing = "\n".join(paths)
    parsed = []

    def fake_read(path):
        if path == agent.REQUEST:
            return None
        parsed.append(path)
        return {"request_id": Path(path).stem, "action": "status"}

    with patch.object(agent, "run_git", return_value=path_listing):
        with patch.object(agent, "remote_request_report_status", return_value=(None, "")):
            with patch.object(agent, "read_request", side_effect=fake_read):
                with patch.object(agent, "archive_terminal_queue_manifests") as archive:
                    pending = agent.read_requests()
    assert len(pending) == 600, len(pending)
    assert len(parsed) == 600, len(parsed)
    archive.assert_not_called()

    archived_batches = []
    with patch.object(agent, "run_git", return_value=path_listing):
        with patch.object(agent, "remote_request_report_status", return_value=("passed", "done")):
            with patch.object(agent, "read_request", side_effect=fake_read):
                with patch.object(agent, "update_request_state"):
                    with patch.object(
                        agent, "archive_terminal_queue_manifests",
                        side_effect=lambda ids: archived_batches.append(list(ids)) or len(ids),
                    ):
                        terminal = agent.read_requests()
    assert terminal == []
    assert len(archived_batches) == 1
    assert len(archived_batches[0]) == agent.MAX_QUEUE_ARCHIVE_BATCH == 200
    assert archived_batches[0] == [Path(item).stem for item in sorted(paths)[:200]]
    print("PASS: 600 active manifests are scanned; terminal entries are skipped and archived in bounded 200-item batches.")


def check_legacy_request_is_not_replayed_after_durable_report():
    legacy = {"request_id": "legacy-request-20261210", "action": "status"}
    updates = []

    with patch.object(agent, "read_request", return_value=legacy):
        with patch.object(agent, "remote_request_report_status", return_value=("passed", "already done")):
            with patch.object(agent, "update_request_state", side_effect=lambda *args: updates.append(args)):
                with patch.object(agent, "run_git", return_value=""):
                    assert agent.read_requests() == []
    assert updates == [("legacy-request-20261210", "passed", "already done")]

    with patch.object(agent, "read_request", return_value=legacy):
        with patch.object(agent, "remote_request_report_status", return_value=("running", "in progress")):
            with patch.object(agent, "update_request_state"):
                with patch.object(agent, "run_git", return_value=""):
                    assert agent.read_requests() == []

    with patch.object(agent, "read_request", return_value=legacy):
        with patch.object(agent, "remote_request_report_status", return_value=(None, "")):
            with patch.object(agent, "run_git", return_value=""):
                pending = agent.read_requests()
    assert pending == [legacy]
    print("PASS: legacy next.json requests are reconciled against durable reports and are not replayed.")


def check_terminal_requests_are_reconciled_from_durable_reports():
    done = agent.REQUEST_QUEUE + "/done-request-20261209.json"
    blocked = agent.REQUEST_QUEUE + "/blocked-request-20261209.json"
    pending = agent.REQUEST_QUEUE + "/pending-request-20261209.json"
    running = agent.REQUEST_QUEUE + "/running-request-20261209.json"
    paths = "\n".join((done, blocked, pending, running))
    parsed, updates, archives = [], [], []

    def fake_read(path):
        if path == agent.REQUEST:
            return None
        parsed.append(path)
        return {"request_id": Path(path).stem, "action": "status"}

    reports = {
        "done-request-20261209": ("passed", "done"),
        "blocked-request-20261209": ("blocked", "blocked"),
        "pending-request-20261209": (None, ""),
        "running-request-20261209": ("running", "in progress"),
    }
    with patch.object(agent, "run_git", return_value=paths):
        with patch.object(agent, "load_state", return_value={"request_statuses": {}}):
            with patch.object(agent, "remote_request_report_status", side_effect=lambda rid: reports[rid]):
                with patch.object(agent, "update_request_state", side_effect=lambda *args: updates.append(args)):
                    with patch.object(agent, "read_request", side_effect=fake_read):
                        with patch.object(agent, "archive_terminal_queue_manifests",
                                          side_effect=lambda ids: archives.append(list(ids)) or len(ids)):
                            requests = agent.read_requests()
    assert [item["request_id"] for item in requests] == ["pending-request-20261209"]
    assert parsed == [pending], parsed
    assert archives == [["blocked-request-20261209", "done-request-20261209"]], archives
    assert {item[0]: item[1] for item in updates} == {
        "done-request-20261209": "passed",
        "blocked-request-20261209": "blocked",
        "running-request-20261209": "running",
    }


def check_reload_retry_does_not_restart_a_recovered_service():
    """A timed-out runit command must not restart Admin or Supervisor after PID recovery."""
    assert agent._reload_pid_changed_after_attempt({"old_pid": 100}, True, 101)
    assert not agent._reload_pid_changed_after_attempt({"old_pid": 100}, True, 100)
    assert not agent._reload_pid_changed_after_attempt({"old_pid": 100}, False, 101)
    assert not agent._reload_pid_changed_after_attempt({}, True, 101)

    admin_state = {
        "admin_code_fingerprint": "old",
        "admin_reload_pending": {
            "fingerprint": "new", "detected_at": 1,
            "last_attempt_at": 800, "old_pid": 100,
        },
    }
    admin_saved = []
    with patch.object(agent, "load_state", return_value=dict(admin_state)), \
         patch.object(agent, "save_state", side_effect=lambda value: admin_saved.append(dict(value))), \
         patch.object(agent, "admin_code_fingerprint", return_value="new"), \
         patch.object(agent, "validate_admin_sources"), \
         patch.object(agent, "admin_service_command", return_value="sv"), \
         patch.object(agent, "admin_service_status", return_value=(True, 101, "run: admin")), \
         patch.object(agent.time, "time", return_value=1000), \
         patch.object(agent.subprocess, "run", side_effect=AssertionError("must not restart recovered Admin")):
        agent.process_admin_code_reload()
    assert admin_saved and admin_saved[-1]["admin_code_fingerprint"] == "new"
    assert "admin_reload_pending" not in admin_saved[-1]

    class FakeResult:
        def fetchone(self): return ("normal",)
        def fetchall(self): return []

    class FakeDB:
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def execute(self, *args, **kwargs): return FakeResult()

    supervisor_state = {
        "creator_supervisor_code_fingerprint": "old",
        "creator_supervisor_reload_pending": {
            "fingerprint": "new", "detected_at": 1,
            "last_attempt_at": 800, "old_pid": 100,
        },
    }
    supervisor_saved = []
    with patch.object(agent, "load_state", return_value=dict(supervisor_state)), \
         patch.object(agent, "save_state", side_effect=lambda value: supervisor_saved.append(dict(value))), \
         patch.object(agent, "creator_supervisor_code_fingerprint", return_value="new"), \
         patch.object(agent, "validate_creator_supervisor_source"), \
         patch.object(agent, "admin_service_command", return_value="sv"), \
         patch.object(agent, "creator_supervisor_service_status", return_value=(True, 101, "run: creator")), \
         patch.object(agent.sqlite3, "connect", return_value=FakeDB()), \
         patch.object(agent.time, "time", return_value=1000), \
         patch.object(agent.subprocess, "run", side_effect=AssertionError("must not restart recovered Supervisor")):
        agent.process_creator_supervisor_reload()
    assert supervisor_saved and supervisor_saved[-1]["creator_supervisor_code_fingerprint"] == "new"
    assert "creator_supervisor_reload_pending" not in supervisor_saved[-1]
    source = Path(agent.__file__).read_text(encoding="utf-8")
    assert source.count("_reload_pid_changed_after_attempt(pending, running, old_pid)") == 2
    assert source.count('pending["old_pid"] = old_pid') == 2
    assert '[sv, "-w", "30", "restart", ADMIN_SERVICE_NAME]' in source
    assert '[sv, "-w", "30", "restart", CREATOR_SUPERVISOR_SERVICE_NAME]' in source
    print("PASS: Admin and Creator Supervisor reload retries verify prior PID recovery and use bounded runit waits.")


def check_orphaned_running_test_reports_expire_only_after_worker_exit():
    old = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - 7200, timezone.utc).isoformat()
    report = {
        "request_id": "stale-pipeline-test-20261223",
        "action": "pipeline_test",
        "status": "running",
        "checked_at": old,
    }
    with patch.object(agent, "_REQUEST_FUTURES", {}), \
         patch.object(agent, "_REQUEST_FUTURE_ACTIONS", {}), \
         patch.object(agent, "_request_worker_still_active", return_value=False):
        stale = agent._stale_running_report(report, report["request_id"])
    assert stale and "no matching worker process remains" in stale
    with patch.object(agent, "_REQUEST_FUTURES", {}), \
         patch.object(agent, "_REQUEST_FUTURE_ACTIONS", {}), \
         patch.object(agent, "_request_worker_still_active", return_value=True):
        assert agent._stale_running_report(report, report["request_id"]) is None
    syntax_report = dict(report, action="syntax_check")
    with patch.object(agent, "_request_worker_still_active", return_value=False):
        assert agent._stale_running_report(syntax_report, syntax_report["request_id"])
    recent = dict(report, checked_at=datetime.now(timezone.utc).isoformat())
    with patch.object(agent, "_request_worker_still_active", return_value=False):
        assert agent._stale_running_report(recent, recent["request_id"]) is None
    print("PASS: orphaned isolated tests are marked stale only after timeout and exact worker absence.")


def check_offline_suite_matches_current_stickmen_renderer_migration():
    source = Path(agent.__file__).read_text(encoding="utf-8")
    assert "tools/osatura_adapter_tests.py" not in source
    assert "engine/pipeline/osatura_renderer.py" not in source
    assert "resolve_osatura_binary()" not in source
    assert '("Stickmen animated preview and no-legacy-renderer contract"' in source
    assert '"tools/animation_2d_preview.py"' in source
    for marker in ("_PACKAGE_ACTIONS = {", "owner_gated_actions = {",
                   "if action not in {", "safe_actions = {"):
        region = source.split(marker, 1)[1].split("}", 1)[0]
        assert "osatura" not in region.casefold(), marker
    print("PASS: offline and AN pipeline validation use the current Stickmen preview and no longer require removed Ostaura adapters.")


if __name__ == "__main__":
    tests = (
        check_legacy_request_is_not_replayed_after_durable_report,
        check_terminal_requests_are_reconciled_from_durable_reports,
        check_queue_handles_more_than_500_entries_and_bounds_archive_batches,
        check_request_archive_is_excluded_from_source_sync,
        check_terminal_queue_manifest_is_archived_atomically,
        check_change_id_rollback_is_conflict_safe,
        check_reload_retry_does_not_restart_a_recovered_service,
        check_orphaned_running_test_reports_expire_only_after_worker_exit,
        check_offline_suite_matches_current_stickmen_renderer_migration,
        check_bounded_large_manifests_are_accepted,
    )
    for test in tests:
        print("RUN:", test.__name__, flush=True)
        test()
        print("PASS:", test.__name__, flush=True)
    print("PASS: durable terminal reports prevent queue replay; bounded manifests remain readable.")
