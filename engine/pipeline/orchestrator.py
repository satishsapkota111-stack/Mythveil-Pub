"""Approval-gated production orchestration with optional Agnes Creator rendering."""
from __future__ import annotations

import os
import json

from production_modes import CF, AG
from pipeline.workflow_routing import CF_RENDERER, STICKMEN_RENDERER, AGNES_RENDERER, renderer_for_workflow
from pipeline.approvals import require_approval
from pipeline.animation_2d import build_animation_plan
from pipeline.metadata import build_metadata
from pipeline.production import validate_script, make_audio, generate_images, read_script
from pipeline.illustrated_renderer import render_illustrated_2d_video
from pipeline.state import load_job, job_dir, set_stage


def _stage_status(job_id: str, name: str) -> str:
    return str(load_job(job_id).get("stages", {}).get(name, {}).get("status", "waiting"))


def _prepare_resumable_stage(job_id: str, name: str) -> None:
    """Retry only a failed post-script production stage; preserve completed work."""
    if _stage_status(job_id, name) == "failed":
        set_stage(
            job_id, name, "waiting",
            "Approved production retry: retrying this failed stage; completed earlier stages are preserved."
        )


def _uses_agnes_creator_provider(workflow: object, job: dict) -> bool:
    """Resolve the configured special-workflow provider and standard Creator jobs by frozen mode."""
    name = str(workflow or "creator").strip().casefold().replace("-", "_").replace(" ", "_")
    if name in {"how", "how_documentary", "whatif", "what_if", "whatif_documentary", "why", "why_documentary"}:
        # New special jobs freeze their code-owned generator independently of
        # the Creator's Admin assignment. Legacy manifests keep their old field.
        mode_snapshot = job.get("special_generator_snapshot")
        return renderer_for_workflow(name, mode_snapshot) == AGNES_RENDERER
    if name not in {"creator", "trends", "script", "ready_script", "creator_script"}:
        return False
    from pipeline.niche_config import resolve_production_mode
    mode = resolve_production_mode(job)
    provider = str(job.get("video_provider_snapshot") or ("agnes" if mode == AG else "native")).strip().casefold()
    if provider not in {"native", "agnes"}:
        raise ValueError("Job contains an unsupported frozen video provider.")
    if mode == AG and provider != "agnes":
        raise ValueError("Ag mode requires the Agnes renderer; refusing a mismatched job snapshot.")
    return provider == "agnes"



def _render_creator_video(job_id: str, renderer: str, use_agnes: bool):
    """Dispatch to the renderer frozen for this Creator job."""
    if use_agnes:
        from pipeline.agnes_renderer import render_agnes_video
        return render_agnes_video(job_id)
    if renderer == STICKMEN_RENDERER:
        from pipeline.stickmen_renderer import render_stickmen_video
        return render_stickmen_video(job_id)
    if renderer == CF_RENDERER:
        return render_illustrated_2d_video(job_id)
    raise ValueError("Unsupported Creator renderer; refusing an implicit fallback.")


def run_approved_production(job_id: str) -> dict:
    """Run approved production; permit only a validated exact-job recovery retry."""
    job = load_job(job_id)
    recovery_state = job.get("recovery_state")
    try:
        recovery_attempts = int(job.get("production_recovery_attempts", 0) or 0)
    except (TypeError, ValueError):
        recovery_attempts = 0
    allow_job_scoped_recovery = recovery_state in {
        "production_failed_retained", "awaiting_renderer_install"
    } or (
        recovery_state == "production_recovery_running"
        and job.get("overall_status") == "production_recovering"
        and recovery_attempts >= 1
    )
    require_approval(
        job_id, "idea",
        allow_job_scoped_recovery=allow_job_scoped_recovery,
    )
    job = load_job(job_id)
    from pipeline.niche_config import resolve_production_mode
    mode = resolve_production_mode(job)
    workflow = job.get("workflow") or job.get("pipeline") or "creator"
    renderer = renderer_for_workflow(workflow, mode)
    use_agnes = _uses_agnes_creator_provider(workflow, job)
    if mode == AG and renderer != AGNES_RENDERER:
        raise RuntimeError("Ag mode did not resolve to the Agnes renderer.")

    # An incomplete script blocks production, but must not destroy a recoverable
    # approved idea. The Creator recovery worker retries this exact job in place,
    # reusing completed research and preserving any valid script artifact.
    if _stage_status(job_id, "script") != "complete":
        job = load_job(job_id)
        detail = str(job.get("retryable_error") or job.get("failure") or
                     "The script is missing or incomplete.")
        job["overall_status"] = "retryable"
        job["retryable_error"] = detail[:1000]
        job["recovery_state"] = "script_generation_retryable"
        job["recovery_note"] = (
            "Production is blocked until a complete script exists. Keep the original "
            "idea and approvals; retry script generation in this same job, reuse "
            "completed research, and preserve any valid script. Do not create a duplicate."
        )
        failed_stage = job.setdefault("stages", {}).setdefault("script", {})
        failed_stage["status"] = "failed"
        failed_stage["detail"] = detail[:700]
        from pipeline.state import save_job
        save_job(job)
        raise RuntimeError(
            "Script generation is incomplete. The original job remains retryable; "
            "the Creator recovery worker may repair it after checking Admin access and "
            "quota. No production stage was started."
        )

    job = load_job(job_id)
    job["overall_status"] = "production_resuming"
    job["failure"] = None
    from pipeline.state import save_job
    save_job(job)

    _prepare_resumable_stage(job_id, "images")
    if _stage_status(job_id, "images") != "complete":
        if use_agnes:
            set_stage(job_id, "images", "complete",
                      "Agnes creates moving scene clips directly; no Cf image plates or image-provider calls.")
        elif renderer == CF_RENDERER:
            generate_images(job_id)
        elif renderer == STICKMEN_RENDERER:
            set_stage(job_id, "images", "complete",
                      "Stickmen scenes are drawn from the approved story plan; no Stickmen artwork plates are required.")
        else:
            raise ValueError("Unsupported Creator renderer; refusing an implicit fallback.")

    _prepare_resumable_stage(job_id, "audio_captions")
    audio_dir = job_dir(job_id) / "audio"
    audio_file = audio_dir / "narration.wav"
    timeline_file = audio_dir / "audio_timeline.json"
    timeline_ready = False
    if audio_file.is_file() and not audio_file.is_symlink() and audio_file.stat().st_size >= 4096 \
            and timeline_file.is_file() and not timeline_file.is_symlink():
        try:
            timeline_data = json.loads(timeline_file.read_text(encoding="utf-8"))
            if not isinstance(timeline_data, dict):
                raise ValueError("Audio timeline must be a JSON object.")
            segments = timeline_data.get("segments")
            expected_scenes = {
                index for index, scene in enumerate(read_script(job_id).get("scenes", []))
                if str(scene.get("narration_segment", "")).strip()
            }
            measured_scenes = {
                int(item["scene_index"]) for item in segments
                if isinstance(item, dict) and isinstance(item.get("scene_index"), int)
            } if isinstance(segments, list) else set()
            timeline_ready = (
                timeline_data.get("schema_version") in {1, 2}
                and isinstance(segments, list) and bool(segments)
                and float(timeline_data.get("duration_seconds", 0)) > 0
                and expected_scenes <= measured_scenes
            )
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            timeline_ready = False
    # Older completed jobs can have a green stage marker but no measured timing
    # artifact. Treat the artifact as the source of truth and rebuild audio/timing.
    if _stage_status(job_id, "audio_captions") != "complete" or not timeline_ready:
        make_audio(job_id)

    plan = job_dir(job_id) / "script" / "animation_2d.json"
    if not plan.is_file():
        build_animation_plan(job_id)

    _prepare_resumable_stage(job_id, "render")
    if _stage_status(job_id, "render") != "complete":
        _render_creator_video(job_id, renderer, use_agnes)

    metadata = job_dir(job_id) / "reports" / "platform_metadata.json"
    if not metadata.is_file():
        build_metadata(job_id)

    final_job = load_job(job_id)
    final_job["overall_status"] = "awaiting_video_review"
    final_job["failure"] = None
    from pipeline.state import save_job
    save_job(final_job)
    final_job = load_job(job_id)
    return {
        "job_id": job_id,
        "status": "awaiting_video_review",
        "visual_mode": mode,
        "video_provider": "agnes" if use_agnes else renderer,
        "video": final_job.get("outputs", {}).get("video"),
        "telegram_video": final_job.get("outputs", {}).get("telegram_video"),
        "metadata": str(metadata),
        "next_approval": "finished_video",
        "private_upload_started": False,
        "public_release_started": False,
    }
