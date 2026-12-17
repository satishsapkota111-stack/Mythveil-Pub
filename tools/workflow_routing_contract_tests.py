#!/usr/bin/env python3
"""Regression contract: future Creators and every Mythveil renderer workflow."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "engine"))

from pipeline.workflow_routing import (  # noqa: E402
    CF_RENDERER, STICKMEN_RENDERER, AGNES_RENDERER, creator_storage_root,
    renderer_for_workflow, video_provider_label, special_workflow_generator,
    SPECIAL_WORKFLOW_GENERATORS,
)
from production_modes import CF, AN  # noqa: E402
from pipeline.orchestrator import _uses_agnes_creator_provider


def test_creator_storage_is_dynamic_and_backward_compatible():
    root = Path("/tmp/mythveil-routing-contract")
    assert creator_storage_root("mythveil_creator", root) == root / "creator"
    assert creator_storage_root("creator_2", root) == root / "creators" / "creator_2"
    assert creator_storage_root("future_creator_2042", root) == root / "creators" / "future_creator_2042"
    for invalid in ("", "../escape", "two words", "x" * 65):
        try:
            creator_storage_root(invalid, root)
        except ValueError:
            pass
        else:
            raise AssertionError("Unsafe Creator ID accepted: " + repr(invalid))


def test_only_cf_uses_static_visual_renderer():
    assert renderer_for_workflow("creator", "Cf") == CF_RENDERER
    assert renderer_for_workflow("trends", "2d") == CF_RENDERER
    assert renderer_for_workflow("script", "Cf") == CF_RENDERER
    assert renderer_for_workflow("ready_script", "2d") == CF_RENDERER
    assert renderer_for_workflow("creator", "An") == STICKMEN_RENDERER
    assert renderer_for_workflow("trends", "3d") == STICKMEN_RENDERER
    assert renderer_for_workflow("script", "An") == STICKMEN_RENDERER


def test_special_workflows_use_stickmen_by_default():
    for workflow in ("how", "how_documentary", "whatif", "what_if", "whatif_documentary", "why", "why_documentary"):
        assert renderer_for_workflow(workflow) == STICKMEN_RENDERER
        # A new special job cannot inherit or override the Creator's Admin mode.
        for invalid_override in ("Cf", "Ag"):
            try:
                renderer_for_workflow(workflow, invalid_override)
            except ValueError:
                pass
            else:
                raise AssertionError("Special workflow accepted a non-code generator override.")
        assert renderer_for_workflow(workflow, "An") == STICKMEN_RENDERER


def test_special_workflow_production_dispatch_uses_stickmen_by_default():
    for workflow in ("how", "how_documentary", "whatif", "what_if", "whatif_documentary", "why", "why_documentary"):
        assert _uses_agnes_creator_provider(workflow, {}) is False
        assert _uses_agnes_creator_provider(workflow, {"special_generator_snapshot": "An"}) is False
        # Special jobs are OSATURA-only. Reject stale standard-renderer
        # snapshots rather than silently rerouting them to Agnes or Cf.
        for invalid_snapshot in ("Cf", "Ag"):
            try:
                _uses_agnes_creator_provider(
                    workflow, {"special_generator_snapshot": invalid_snapshot}
                )
            except ValueError:
                pass
            else:
                raise AssertionError(
                    "Special workflow accepted invalid frozen renderer " + invalid_snapshot
                )
    assert _uses_agnes_creator_provider("creator", {"production_mode_snapshot": "An"}) is False
    assert _uses_agnes_creator_provider("creator", {"production_mode_snapshot": "Ag"}) is True

def test_provider_labels_match_the_frozen_renderer():
    assert video_provider_label("creator", "Cf", "native") == "Cf illustrated video"
    assert video_provider_label("creator", "An", "native") == "Stickmen-style An animation video"
    assert video_provider_label("creator", "Ag", "agnes") == "Agnes AI-generated video"
    # Explicit legacy Agnes snapshots remain Agnes even on a Cf/An mode.
    assert video_provider_label("creator", "Cf", "agnes") == "Agnes AI-generated video"
    for workflow in ("how", "whatif", "why"):
        assert video_provider_label(workflow, "An", "native") == "Stickmen-style An animation video"
        for mode, provider in (("Cf", "native"), ("Ag", "agnes")):
            try:
                video_provider_label(workflow, mode, provider)
            except ValueError:
                pass
            else:
                raise AssertionError("Special workflow accepted a non-OSATURA provider snapshot.")
    for mode, provider in (("Ag", "native"), ("An", "unknown")):
        try:
            video_provider_label("creator", mode, provider)
        except ValueError:
            pass
        else:
            raise AssertionError("Mismatched renderer/provider snapshot accepted")



def test_special_generator_config_is_code_owned_and_job_snapshots_are_stable():
    original = dict(SPECIAL_WORKFLOW_GENERATORS)
    try:
        for workflow in ("how", "whatif", "why"):
            assert special_workflow_generator(workflow) == AN
        # A persisted job keeps its original renderer even after the default
        # mapping is edited for future jobs.
        frozen = special_workflow_generator("how")
        SPECIAL_WORKFLOW_GENERATORS["how"] = CF
        assert special_workflow_generator("how") == CF
        try:
            special_workflow_generator("how", frozen)
        except ValueError:
            pass
        else:
            raise AssertionError("New special jobs must reject non-code generator overrides.")
        # A new job uses the new code-owned default; an existing frozen An
        # snapshot remains OSATURA even after the default mapping changes.
        assert renderer_for_workflow("how", frozen) == STICKMEN_RENDERER
        assert renderer_for_workflow("how") == CF_RENDERER
    finally:
        SPECIAL_WORKFLOW_GENERATORS.clear()
        SPECIAL_WORKFLOW_GENERATORS.update(original)

def test_standard_creator_jobs_fail_closed_without_admin_mode():
    try:
        renderer_for_workflow("creator")
    except PermissionError:
        pass
    else:
        raise AssertionError("Standard Creator production must require Admin mode")


def main():
    tests = [
        test_creator_storage_is_dynamic_and_backward_compatible,
        test_only_cf_uses_static_visual_renderer,
        test_special_workflows_use_stickmen_by_default,
        test_special_workflow_production_dispatch_uses_stickmen_by_default,
        test_special_generator_config_is_code_owned_and_job_snapshots_are_stable,
        test_provider_labels_match_the_frozen_renderer,
        test_standard_creator_jobs_fail_closed_without_admin_mode,
    ]
    for test in tests:
        test()
        print("PASS:", test.__name__)
    print("PASS: creator-independent workflow routing contract")


if __name__ == "__main__":
    main()
