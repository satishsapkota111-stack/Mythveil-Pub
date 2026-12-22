#!/usr/bin/env python3
"""Offline contract test for the inline private render-queue source selector."""
from __future__ import annotations

import json
import os
import re
import tempfile
import textwrap
from pathlib import Path
from unittest.mock import patch


WORKFLOW = Path(".github/workflows/mythveil-render.yml")


def selector_source() -> str:
    source = WORKFLOW.read_text(encoding="utf-8")
    marker = "- name: Select one pending private production job"
    start = source.index(marker)
    script_start = source.index("python - <<'PY'", start) + len("python - <<'PY'\n")
    script_end = source.index("\n          PY", script_start)
    return textwrap.dedent(source[script_start:script_end])


def run_selector(requests: list[dict]) -> str:
    script = selector_source()
    with tempfile.TemporaryDirectory(prefix="mythveil-queue-selector-") as temp:
        root = Path(temp)
        queue = root / "render-queue" / "requests"
        queue.mkdir(parents=True)
        for request in requests:
            (queue / (request["job_id"] + ".json")).write_text(
                json.dumps(request), encoding="utf-8"
            )
        env_file = root / "github_env"
        previous = Path.cwd()
        try:
            os.chdir(root)
            with patch.dict(os.environ, {"GITHUB_ENV": str(env_file)}):
                exec(compile(script, "inline-queue-selector", "exec"), {})
        finally:
            os.chdir(previous)
        return env_file.read_text(encoding="utf-8") if env_file.exists() else ""


def test_valid_request_exports_exact_immutable_sha():
    sha = "a" * 40
    output = run_selector([{
        "job_id": "mv_queue_test_01",
        "engine": "director",
        "queue": {
            "schema_version": 1,
            "status": "ready",
            "source_ref": sha,
            "source_commit": sha,
            "source_branch": "bridge-prep",
        },
    }])
    for expected in (
        "RENDER_JOB_ID=mv_queue_test_01",
        "RENDER_ENGINE=director",
        "RENDER_SOURCE_REF=" + sha,
        "RENDER_EXPECTED_SOURCE_COMMIT=" + sha,
    ):
        assert expected in output, (expected, output)


def test_branch_name_or_malformed_sha_is_rejected():
    for source_ref in ("integration/branch-name", "not-a-sha"):
        request = {
            "job_id": "mv_queue_test_02",
            "engine": "stickstage",
            "queue": {
                "schema_version": 1,
                "status": "ready",
                "source_ref": source_ref,
                "source_branch": "bridge-prep",
            },
        }
        assert run_selector([request]) == "RENDER_ENGINE=idle\\n"


def test_unapproved_source_branch_is_rejected():
    sha = "a" * 40
    request = {
        "job_id": "mv_queue_test_04",
        "engine": "director",
        "queue": {
            "schema_version": 1,
            "status": "ready",
            "source_ref": sha,
            "source_commit": sha,
            "source_branch": "unapproved/branch",
        },
    }
    assert run_selector([request]) == "RENDER_ENGINE=idle\\n"


def test_mismatched_source_fields_are_rejected():
    request = {
        "job_id": "mv_queue_test_03",
        "engine": "director",
        "queue": {
            "schema_version": 1,
            "status": "ready",
            "source_ref": "a" * 40,
            "source_commit": "b" * 40,
            "source_branch": "bridge-prep",
        },
    }
    assert run_selector([request]) == "RENDER_ENGINE=idle\\n"


def test_mixed_queue_skips_invalid_but_selects_valid():
    bad = {
        "job_id": "mv_queue_legacy",
        "engine": "stickstage",
        "queue": {"schema_version": 1, "status": "ready"},
    }
    good_sha = "c" * 40
    good = {
        "job_id": "mv_queue_valid",
        "engine": "director",
        "queue": {
            "schema_version": 1,
            "status": "ready",
            "source_ref": good_sha,
            "source_commit": good_sha,
            "source_branch": "bridge-prep",
        },
    }
    output = run_selector([bad, good])
    assert "RENDER_JOB_ID=mv_queue_valid" in output
    assert "RENDER_SOURCE_REF=" + good_sha in output


def test_empty_queue_is_idle():
    assert run_selector([]) == "RENDER_ENGINE=idle\n"


if __name__ == "__main__":
    test_valid_request_exports_exact_immutable_sha()
    test_branch_name_or_malformed_sha_is_rejected()
    test_mismatched_source_fields_are_rejected()
    test_unapproved_source_branch_is_rejected()
    test_mixed_queue_skips_invalid_but_selects_valid()
    test_empty_queue_is_idle()
    print("PASS: queue selector enforces immutable source commits and fails closed.")
