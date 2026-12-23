"""Independent How/What If/Why Director rendering through the hosted B10 lane.

Special workflows keep their own job stores and approval state. This adapter receives
only the validated Director plan plus the already-approved narration/subtitle assets;
it never loads Creator job state or falls back to StickStage/Ostaura.
"""
from __future__ import annotations

import hashlib
import shutil
import subprocess
import json
from pathlib import Path

from pipeline.director_project import validate_director_plan, retime_director_plan
from pipeline.remote_renderer_client import dispatch_and_download
from pipeline.director_native_authoring import normalize_native_payload, validate_native_payload, materialize_native_project

SPECIAL_NATIVE_B10_READY = False  # Keep closed until full hosted renders pass review.


def compile_special_director_plan(script, duration):
    """Require an authored Director plan; never infer acting from narration."""
    if not isinstance(script, dict) or not isinstance(script.get("director_plan"), dict):
        raise ValueError("Special scripts must include an explicit top-level director_plan.")
    plan = validate_director_plan(script["director_plan"])
    return retime_director_plan(plan, float(duration))


def _verify_special_render(result, root, duration):
    """Verify hosted Director output before exposing a clip to the legacy mux stage."""
    path = Path(result.get("telegram_video") or "")
    if path.is_symlink() or not path.is_file():
        raise RuntimeError("Hosted Director did not return a safe Telegram MP4.")
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError as exc:
        raise RuntimeError("Director output escaped the private render directory.") from exc
    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries",
         "stream=codec_type,codec_name,width,height,avg_frame_rate", "-show_entries",
         "format=duration", "-of", "json", str(path)],
        capture_output=True, text=True, timeout=60, check=True,
    )
    data = json.loads(probe.stdout)
    streams = data.get("streams") or []
    video = next((item for item in streams if item.get("codec_type") == "video"), None)
    audio = next((item for item in streams if item.get("codec_type") == "audio"), None)
    measured = float((data.get("format") or {}).get("duration") or 0)
    if not video or (video.get("codec_name"), video.get("width"), video.get("height")) != ("h264", 1080, 1920):
        raise RuntimeError("Director special output must be H.264 1080x1920.")
    if not audio or audio.get("codec_name") != "aac":
        raise RuntimeError("Director special output must contain AAC audio.")
    rate = str(video.get("avg_frame_rate") or "0/1")
    try:
        n, d = rate.split("/", 1)
        fps = float(n) / max(float(d), 0.000001)
    except (ValueError, ZeroDivisionError):
        fps = 0.0
    if fps < 30 or not 55 <= measured <= 180 or abs(measured - float(duration)) > 2:
        raise RuntimeError("Director special output failed 30-fps, legacy 55–180s compatibility or narration-sync QA.")
    if path.stat().st_size > 48_000_000:
        raise RuntimeError("Director special Telegram MP4 exceeds 48 MB.")
    return {"duration_seconds": measured, "fps": fps, "width": 1080, "height": 1920}


def render_director_workflow_clips(
    job_id, workflow, script, plan, render_dir, stage_callback=None, assets=None
):
    workflow_name = str(workflow or "").strip().casefold()
    if workflow_name not in {"how", "whatif", "why"}:
        raise ValueError("Director special adapter accepts only How, What If and Why jobs.")
    normalized = validate_director_plan(plan)
    if not isinstance(script, dict) or not str(script.get("narration") or "").strip():
        raise ValueError("Director special job needs its approved narration transcript.")
    if not isinstance(assets, dict):
        raise ValueError("Director special job must supply private narration and word-subtitle assets.")
    required_assets = ("narration_audio", "audio_timeline", "word_subtitles")
    missing_assets = [name for name in required_assets if not assets.get(name)]
    if missing_assets:
        raise ValueError(
            "Director special job is missing required measured assets: "
            + ", ".join(missing_assets)
        )
    narration = Path(assets["narration_audio"])
    timeline = Path(assets["audio_timeline"])
    subtitles = Path(assets["word_subtitles"])
    for label, path in (("narration", narration), ("audio timeline", timeline), ("word subtitles", subtitles)):
        if path.is_symlink() or not path.is_file() or path.stat().st_size < 100:
            raise FileNotFoundError("Director special " + label + " asset is missing or unsafe.")

    root = Path(render_dir)
    if root.is_symlink():
        raise PermissionError("Director special render directory cannot be a symlink.")
    root.mkdir(parents=True, exist_ok=True)
    # A namespaced render identity prevents collisions with Creator jobs that may
    # share the same human-readable job ID in the private render queue.
    render_digest = hashlib.sha256(str(job_id).encode("utf-8")).hexdigest()[:24]
    render_id = "special_" + workflow_name + "_" + render_digest

    if stage_callback:
        stage_callback(job_id, "render", "running",
                       "Submitting the independent special-workflow plan to hosted Director B10.")
    native_payload = script.get("director_native_project")
    if native_payload is None and script.get("scene_source"):
        native_payload = {"scene_source": script["scene_source"]}
    if not isinstance(native_payload, dict):
        raise ValueError("Director special scripts must include story-specific native scene_source code.")
    native_project = root / (render_id + "_native_project")
    try:
        # Rebuild the deterministic manifest against measured narration duration;
        # preserve only the AI-authored scene_source, never a stale manifest.
        native_payload = normalize_native_payload(
            {"scene_source": native_payload.get("scene_source")},
            normalized, render_id,
        )
        native_payload = validate_native_payload(native_payload, render_id)
        materialize_native_project(native_payload, render_id, narration, native_project)
    except Exception as exc:
        raise RuntimeError("Director special native B10 authoring/package failed: " + str(exc)) from exc
    result = dispatch_and_download(
        render_id,
        "director",
        normalized,
        root,
        assets={"narration_audio": narration, "audio_timeline": timeline,
                "word_subtitles": subtitles},
        native_project_path=native_project,
    )
    downloaded = Path(result["telegram_video"])
    _verify_special_render(result, root, float(normalized["duration_seconds"]))
    clip = root / "director_special_clip_001.mp4"
    if clip.exists() and clip.is_symlink():
        raise PermissionError("Refusing to replace an unsafe Director clip symlink.")
    shutil.copy2(downloaded, clip)
    concat = root / "director_special_concat.txt"
    if concat.is_symlink():
        raise PermissionError("Refusing to replace an unsafe Director concat manifest.")
    concat.write_text("file '" + str(clip.resolve()).replace("'", "'\\''") + "'\n",
                      encoding="utf-8")
    if stage_callback:
        stage_callback(job_id, "render", "running",
                       "Hosted Director B10 clip verified; final audio mux and release checks follow.")
    return concat
