"""Director-backed registry for mode-independent special commands."""
from __future__ import annotations

import importlib
from datetime import datetime, timezone
from typing import Callable

from production_modes import AN, normalize_production_mode
from pipeline.workflow_routing import DIRECTOR_RENDERER, renderer_for_workflow

# Special workflows are always An/Director, regardless of Creator assignment.
_SPECIAL_RENDERER_ADAPTERS: dict[str, tuple[str, str]] = {
    DIRECTOR_RENDERER: ("pipeline.director_special_renderer", "render_director_workflow_clips"),
}


def special_renderer_for(workflow: object, production_mode: object) -> str:
    renderer = renderer_for_workflow(workflow, production_mode)
    if renderer != DIRECTOR_RENDERER:
        raise RuntimeError("Special workflows must use the Director renderer.")
    return renderer


def ensure_special_renderer_available(workflow: object, production_mode: object, job_id: str | None = None) -> str:
    renderer = special_renderer_for(workflow, production_mode)
    module_name, function_name = _SPECIAL_RENDERER_ADAPTERS[renderer]
    module = importlib.import_module(module_name)
    if not callable(getattr(module, function_name, None)):
        raise RuntimeError("Director special-workflow adapter is not installed.")
    if getattr(module, "SPECIAL_NATIVE_B10_READY", False) is not True:
        reason = (
            "Special workflow rendering is paused: its independent native B10 clip-level "
            "adapter is not ready. The approved script and completed assets are retained; "
            "no render was dispatched and no Creator-job, generic compositor or Ostaura fallback is allowed."
        )
        if job_id:
            workflow_name = str(workflow).strip().casefold().replace("-", "_").replace(" ", "_")
            pipeline_name = {"how": "how_pipeline", "whatif": "whatif_pipeline", "why": "why_pipeline"}.get(workflow_name)
            if pipeline_name is None:
                raise ValueError("Unknown special workflow readiness hold target.")
            job_module = importlib.import_module("pipeline." + pipeline_name)
            job = job_module.load_job(job_id)
            stages = job.setdefault("stages", {})
            if ((stages.get("private_upload") or {}).get("status") == "complete"
                    or (stages.get("public_release") or {}).get("status") == "complete"):
                raise PermissionError("A released special-workflow job cannot be moved back to a renderer hold.")
            stages["render"] = {
                "status": "waiting",
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "detail": reason[:800],
            }
            job["overall_status"] = "awaiting_renderer_install"
            job["recovery_state"] = "awaiting_renderer_install"
            job["readiness_hold"] = {
                "stage": "render", "reason": reason,
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            job_module.save_job(job)
        raise RuntimeError(reason)
    return renderer


def render_special_workflow_clips(
    job_id: str,
    workflow: str,
    production_mode: object,
    script: dict,
    plan: dict,
    render_dir,
    stage_callback: Callable | None = None,
    assets: dict | None = None,
):
    renderer = ensure_special_renderer_available(workflow, production_mode)
    module_name, function_name = _SPECIAL_RENDERER_ADAPTERS[renderer]
    adapter = getattr(importlib.import_module(module_name), function_name)
    return adapter(job_id, workflow, script, plan, render_dir,
                   stage_callback=stage_callback, assets=assets)


def special_renderer_output_name(workflow: str, production_mode: object) -> str:
    return DIRECTOR_RENDERER + "_" + str(workflow).casefold()


def special_video_provider_snapshot(production_mode: object) -> str:
    if normalize_production_mode(production_mode) != AN:
        raise ValueError("How, What If and Why are pinned to An (Director).")
    return DIRECTOR_RENDERER


def available_special_renderers() -> tuple[str, ...]:
    ready = []
    for renderer, (module_name, function_name) in sorted(_SPECIAL_RENDERER_ADAPTERS.items()):
        module = importlib.import_module(module_name)
        if (callable(getattr(module, function_name, None))
                and getattr(module, "SPECIAL_NATIVE_B10_READY", False) is True):
            ready.append(renderer)
    return tuple(ready)
