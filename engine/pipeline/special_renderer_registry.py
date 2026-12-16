"""Renderer adapter registry for independent special-command workflows.

How, What If and Why share the standard Stickmen renderer, independently of Creator Admin mode.
"""
from __future__ import annotations

import importlib
from typing import Callable

from production_modes import CF, AN, normalize_production_mode
from pipeline.workflow_routing import (
    CF_RENDERER, STICKMEN_RENDERER, AGNES_RENDERER, renderer_for_workflow,
)

# Adapter contract:
# render_clips(job_id, workflow, script, plan, render_dir, stage_callback=None)
# -> verified concat-list path. The adapter must never silently fall back.
_SPECIAL_RENDERER_ADAPTERS: dict[str, tuple[str, str] | None] = {
    CF_RENDERER: None,       # Install pipeline.cf_special_renderer adapter when verified.
    STICKMEN_RENDERER: ("pipeline.stickmen_special_renderer", "render_stickmen_workflow_clips"),
}


def special_renderer_for(workflow: object, production_mode: object) -> str:
    return renderer_for_workflow(workflow, production_mode)


def ensure_special_renderer_available(workflow: object, production_mode: object) -> str:
    """Fail before approval/audio/quota work if the configured special-workflow generator lacks an adapter."""
    renderer = special_renderer_for(workflow, production_mode)
    if _SPECIAL_RENDERER_ADAPTERS.get(renderer) is None:
        mode = normalize_production_mode(production_mode)
        raise RuntimeError(
            f"{str(workflow).title()} is configured to use {mode.upper()}, but its special-workflow "
            f"renderer adapter ({renderer}) is not installed and independently verified. "
            "The idea and script workflow remain available; no video production was started. "
            "Register and test this adapter in pipeline.special_renderer_registry."
        )
    return renderer


def render_special_workflow_clips(
    job_id: str,
    workflow: str,
    production_mode: object,
    script: dict,
    plan: dict,
    render_dir,
    stage_callback: Callable | None = None,
):
    renderer = ensure_special_renderer_available(workflow, production_mode)
    module_name, function_name = _SPECIAL_RENDERER_ADAPTERS[renderer]
    adapter = getattr(importlib.import_module(module_name), function_name)
    return adapter(
        job_id, workflow, script, plan, render_dir,
        stage_callback=stage_callback,
    )


def special_renderer_output_name(workflow: str, production_mode: object) -> str:
    renderer = special_renderer_for(workflow, production_mode)
    return renderer + "_" + str(workflow).casefold()


def special_video_provider_snapshot(production_mode: object) -> str:
    mode = normalize_production_mode(production_mode)
    if mode != AN:
        raise ValueError("How, What If and Why are pinned to An/Stickmen.")
    return "native"


def available_special_renderers() -> tuple[str, ...]:
    """Renderer IDs with installed adapters; safe for Admin diagnostics and tests."""
    return tuple(sorted(name for name, adapter in _SPECIAL_RENDERER_ADAPTERS.items() if adapter is not None))
