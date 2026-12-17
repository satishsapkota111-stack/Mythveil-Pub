"""Agnes cloud-video renderer for Creator, How and What If jobs."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

from pipeline import agnes_queue_monitor
from pathlib import Path

from pipeline.approvals import require_approval
from pipeline.production import _build_cinematic_audio_mix, read_script
from pipeline.subtitle_engine import write_word_subtitles, write_srt_subtitles, word_subtitle_video_filter
from pipeline.state import job_dir, load_job, save_job, set_stage, fail_job

API_BASE = "https://apihub.agnes-ai.com"
DEFAULT_MODEL = "agnes-video-2.5-flash"
# Paid models require explicit owner configuration; never auto-select them.
MODEL = os.environ.get("MYTHVEIL_AGNES_MODEL", DEFAULT_MODEL).strip() or DEFAULT_MODEL
if MODEL not in {DEFAULT_MODEL, "agnes-video-2.5"}:
    raise ValueError("Unsupported MYTHVEIL_AGNES_MODEL; check the live Agnes model catalogue.")
WIDTH, HEIGHT, FPS = 1080, 1920, 24
MAX_DOWNLOAD_BYTES = 180_000_000


def validate_subtitle_contract():
    """Fail before an Agnes job starts if the replacement word-caption backend is unavailable."""
    if not callable(write_word_subtitles) or not callable(word_subtitle_video_filter):
        raise RuntimeError(
            "Agnes requires callable pipeline.subtitle_engine.write_word_subtitles "
            "and word_subtitle_video_filter; the legacy production.subtitle_video_filter "
            "interface is retired."
        )
    return True


class AgnesAPIError(RuntimeError):
    def __init__(self, message, status=None, retry_after=0, retryable_rejection=False):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after
        self.retryable_rejection = bool(retryable_rejection)


def _json_request(method, url, key, payload=None, timeout=60):
    headers = {"Authorization": "Bearer " + key, "Accept": "application/json"}
    body = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read(4_000_001)
    except urllib.error.HTTPError as exc:
        try:
            detail = exc.read(3000).decode("utf-8", "replace")
        except Exception:
            detail = "provider returned an HTTP error"
        try:
            retry_after = max(0.0, float(exc.headers.get("Retry-After", "0")))
        except (TypeError, ValueError, AttributeError):
            retry_after = 0.0
        detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
        # Explicit Agnes queue-full 503s include data=null and no task ID:
        # these are rejected admissions, unlike ambiguous generic 503s.
        try:
            error_body = json.loads(detail)
        except (TypeError, ValueError):
            error_body = {}
        provider_code = re.sub(
            r"[^a-z0-9]+", "_", str(error_body.get("code") or "").casefold()
        ).strip("_")
        provider_message = str(error_body.get("message") or "").casefold()
        no_task_id = not any(
            error_body.get(name) for name in ("video_id", "task_id", "id")
        )
        queue_full = (
            exc.code == 503
            and (
                provider_code in {"video_queue_full", "video_query_full"}
                or "video query is full" in provider_message
                or "video queue is full" in provider_message
            )
            and "data" in error_body
            and error_body.get("data") is None
            and no_task_id
        )
        raise AgnesAPIError(
            "Agnes HTTP " + str(exc.code) + ": " + detail[:900],
            exc.code, retry_after, retryable_rejection=queue_full
        ) from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise AgnesAPIError("Agnes network error: " + type(exc).__name__) from None
    if len(raw) > 4_000_000:
        raise AgnesAPIError("Agnes response exceeded the 4 MB safety limit.")
    try:
        result = json.loads(raw.decode("utf-8"))
    except (UnicodeError, ValueError):
        raise AgnesAPIError("Agnes returned invalid JSON.") from None
    if not isinstance(result, dict):
        raise AgnesAPIError("Agnes returned an unexpected response shape.")
    return result


def _settings_from_mapping(value):
    if not isinstance(value, dict) or set(value) != {"provider", "api_key"}:
        raise ValueError("Agnes private configuration must contain provider and api_key only.")
    provider = str(value.get("provider") or "native").strip().casefold()
    key = value.get("api_key", "")
    if provider not in {"native", "agnes"}:
        raise ValueError("Agnes provider must be native or agnes.")
    if not isinstance(key, str) or len(key) > 2048 or "\n" in key or "\r" in key:
        raise ValueError("Agnes API key value is invalid.")
    if provider == "agnes" and not key.strip():
        raise ValueError("Agnes provider is enabled but its API key is empty.")
    return {"provider": provider, "api_key": key.strip()}


def load_agnes_settings():
    """Read the optional owner-only key file; environment overrides it."""
    config_dir = Path.home() / ".config" / "mythveil"
    config_path = config_dir / "agnes.json"
    settings = {"provider": "native", "api_key": ""}
    if config_path.exists() or config_path.is_symlink():
        if config_dir.is_symlink() or config_path.is_symlink() or not config_path.is_file():
            raise PermissionError("Agnes private configuration path is unsafe.")
        import stat
        if stat.S_IMODE(config_path.stat().st_mode) & 0o077:
            raise PermissionError("Agnes private configuration must have mode 0600.")
        settings = _settings_from_mapping(json.loads(config_path.read_text(encoding="utf-8")))
    env_provider = os.environ.get("MYTHVEIL_CREATOR_VIDEO_PROVIDER")
    env_key = os.environ.get("MYTHVEIL_AGNES_API_KEY") or os.environ.get("AGNES_API_KEY")
    if env_provider is not None:
        provider = env_provider.strip().casefold()
        if provider not in {"native", "agnes"}:
            raise ValueError("MYTHVEIL_CREATOR_VIDEO_PROVIDER must be native or agnes.")
        settings["provider"] = provider
    if env_key:
        settings["api_key"] = env_key.strip()
    return settings


def _video_id(response):
    value = response.get("video_id") or response.get("task_id") or response.get("id")
    if not isinstance(value, (str, int)) or not str(value).strip():
        raise AgnesAPIError("Agnes create response did not contain a video ID.")
    return str(value).strip()


def _task_ledger_path(work_dir):
    return Path(work_dir) / "agnes_task_ledger.json"


def _load_task_ledger(work_dir):
    path = _task_ledger_path(work_dir)
    if path.is_symlink():
        raise PermissionError("Agnes task ledger must not be a symbolic link.")
    if not path.exists():
        return {}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("Agnes task ledger has an invalid structure.")
    return value


def _save_task_record(work_dir, clip_key, record):
    path = _task_ledger_path(work_dir)
    if path.is_symlink():
        raise PermissionError("Agnes task ledger must not be a symbolic link.")
    ledger = _load_task_ledger(work_dir)
    ledger[str(clip_key)] = dict(record)
    temporary = path.with_name(path.name + ".tmp")
    if temporary.is_symlink():
        raise PermissionError("Agnes task ledger temporary file must not be a symbolic link.")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(ledger, handle, ensure_ascii=False, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _update_task_record(work_dir, clip_key, **updates):
    ledger = _load_task_ledger(work_dir)
    record = dict(ledger.get(str(clip_key)) or {})
    record.update(updates)
    _save_task_record(work_dir, clip_key, record)
    return record


def _submit_or_resume_task(work_dir, clip_key, prompt, seconds, key, job_id):
    """Persist submission intent before POST and reuse a known Agnes task ID."""
    fingerprint = hashlib.sha256(
        (str(prompt) + chr(0) + str(seconds) + chr(0) + MODEL).encode("utf-8")
    ).hexdigest()
    record = _load_task_ledger(work_dir).get(str(clip_key))
    if record:
        if record.get("fingerprint") != fingerprint:
            raise RuntimeError("Agnes clip ledger does not match the approved prompt; refusing duplicate submission.")
        if record.get("video_id"):
            return str(record["video_id"])
        if record.get("status") in {"submitting", "submission_unknown"}:
            raise RuntimeError(
                "Agnes submission outcome is unresolved for " + str(clip_key)
                + "; reconcile provider task history before another POST."
            )
        if record.get("status") not in {"submission_rejected", "queue_waiting"}:
            raise RuntimeError(
                "Agnes clip has a recorded terminal submission state ("
                + str(record.get("status", "unknown")) + "); automatic resubmission is disabled."
            )

    from model_queue import model_queue_lock
    with model_queue_lock("video:agnes:" + MODEL, timeout=None, job_id=job_id):
        # Re-read under the cross-process queue lock to prevent duplicate claims.
        record = _load_task_ledger(work_dir).get(str(clip_key))
        if record:
            if record.get("fingerprint") != fingerprint:
                raise RuntimeError("Agnes clip ledger changed while waiting for the queue.")
            if record.get("video_id"):
                return str(record["video_id"])
            if record.get("status") not in {"submission_rejected", "queue_waiting"}:
                raise RuntimeError(
                    "Agnes clip submission is already recorded as "
                    + str(record.get("status", "unknown")) + "; refusing duplicate POST."
                )
        queue_rejections = int((record or {}).get("queue_rejections", 0) or 0)
        next_attempt_at = float((record or {}).get("next_attempt_at", 0) or 0)
        if next_attempt_at > time.time():
            time.sleep(next_attempt_at - time.time())
        _save_task_record(work_dir, clip_key, {
            "fingerprint": fingerprint, "status": "submitting",
            "requested_seconds": int(seconds), "model": MODEL,
            "prompt": str(prompt),
            "prompt_sha256": hashlib.sha256(str(prompt).encode("utf-8")).hexdigest(),
            "queue_rejections": queue_rejections,
            "started_at": time.time(),
        })
        try:
            def persist_queue_wait(attempt, delay, error):
                nonlocal queue_rejections
                queue_rejections += 1
                _update_task_record(
                    work_dir, clip_key, status="queue_waiting",
                    queue_rejections=queue_rejections,
                    last_queue_error=str(error)[:300],
                    next_attempt_at=time.time() + float(delay),
                    last_queue_rejection_at=time.time(),
                    updated_at=time.time(),
                )
            video_id = _create_task(
                prompt, seconds, key, queue_timeout=None,
                on_queue_wait=persist_queue_wait,
            )
        except Exception as exc:
            if isinstance(exc, AgnesAPIError) and exc.retryable_rejection:
                status = "submission_rejected"
                prior = _load_task_ledger(work_dir).get(str(clip_key), {})
                queue_rejections = int(prior.get("queue_rejections", 0) or 0) + 1
            else:
                status = "submission_unknown" if (
                    not isinstance(exc, AgnesAPIError) or exc.status in {None, 503}
                ) else "submission_failed"
                queue_rejections = None
            updates = {
                "status": status, "error_type": type(exc).__name__,
                "error": str(exc)[:500], "updated_at": time.time(),
            }
            if queue_rejections is not None:
                updates["queue_rejections"] = queue_rejections
            _update_task_record(work_dir, clip_key, **updates)
            raise
        _update_task_record(
            work_dir, clip_key, status="submitted", video_id=video_id,
            submitted_at=time.time(), updated_at=time.time(),
        )
        # Preserve the shared provider submission spacing across Creator processes.
        time.sleep(60)
        return video_id


def _result_url(response):
    metadata = response.get("metadata")
    value = response.get("video_url") or response.get("url")
    if not value and isinstance(metadata, dict):
        value = metadata.get("url")
    if not isinstance(value, str) or not value.strip():
        raise AgnesAPIError("Agnes completed task did not contain a video URL.")
    parsed = urllib.parse.urlparse(value)
    if parsed.scheme != "https" or not parsed.netloc:
        raise AgnesAPIError("Agnes returned a non-HTTPS video URL.")
    return value


def _split_scene_duration(duration):
    """Split long narration beats into model-supported 4–12 second shots."""
    value = float(duration)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("Scene duration must be a positive finite number.")
    count = max(1, int(math.ceil(value / 12.0)))
    while count > 1 and value / count < 4.0:
        count -= 1
    part = value / count
    result = [round(part, 6) for _ in range(count)]
    result[-1] = round(value - sum(result[:-1]), 6)
    return result


def _scene_prompt(scene, plan_scene, part_index, part_count):
    """Build a shot-specific prompt from approved story facts and the visual plan."""
    visual = scene.get("visual") if isinstance(scene.get("visual"), dict) else {}
    direction = plan_scene.get("visual_direction")
    direction = direction if isinstance(direction, dict) else {}

    # The animation plan is the richer source for subject descriptions and camera
    # intent. Preserve approved script characters as well; do not invent a new cast.
    cast = []
    seen = set()
    characters = visual.get("characters") if isinstance(visual.get("characters"), list) else []
    subjects = direction.get("subjects") if isinstance(direction.get("subjects"), list) else []
    for item in characters[:5]:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or item.get("character_id") or "character").strip()
        identity = name.casefold()
        if identity in seen:
            continue
        seen.add(identity)
        design = str(item.get("design") or item.get("description") or "")[:420]
        action = str(item.get("action") or "")[:180]
        cast.append(name + " — identity/design: " + design + "; visible action: " + action)
    for item in subjects[:8]:
        if not isinstance(item, dict):
            continue
        name = str(item.get("id") or item.get("kind") or "subject").strip()
        identity = name.casefold()
        if identity in seen:
            continue
        seen.add(identity)
        kind = str(item.get("kind") or "subject")[:50]
        design = str(item.get("description") or "")[:420]
        action = str(item.get("action") or "")[:180]
        cast.append(name + " (" + kind + ") — identity/design: " + design
                    + "; visible action: " + action)

    props = visual.get("props") if isinstance(visual.get("props"), list) else []
    planned_props = plan_scene.get("background_props")
    if isinstance(planned_props, list):
        props = props + planned_props
    prop_lines = []
    for item in props:
        value = str(item).strip()
        if value and value not in prop_lines:
            prop_lines.append(value[:120])
        if len(prop_lines) >= 8:
            break

    raw_camera = plan_scene.get("camera") or visual.get("camera") or direction.get("camera")
    if isinstance(raw_camera, dict):
        camera = raw_camera.get("shot") or raw_camera.get("type") or "cinematic medium shot"
        camera_move = (raw_camera.get("move") or raw_camera.get("movement")
                       or plan_scene.get("camera_move") or direction.get("camera_move")
                       or "gentle motivated camera movement")
    else:
        camera = raw_camera or "cinematic medium shot"
        camera_move = plan_scene.get("camera_move") or direction.get("camera_move") or "gentle motivated camera movement"
    lighting = direction.get("lighting")
    composition = direction.get("composition")
    style = (
        plan_scene.get("visual_style")
        or direction.get("visual_language")
        or "cinematic, story-specific visual realism"
    )
    setting = visual.get("setting") or plan_scene.get("environment") or "A clear setting grounded in the approved story"
    beat = scene.get("beat") or plan_scene.get("story_action") or "Continue the approved story action"
    action = visual.get("action") or plan_scene.get("story_action") or beat
    narration = str(scene.get("narration_segment") or "")[:600]

    if part_count == 1:
        progression = (
            "Single-shot arc: establish the starting state, show the described physical action "
            "clearly, then hold on its immediate visible result."
        )
    elif part_index == 0:
        progression = (
            "Continuation segment 1: establish the exact setting and subject positions, then "
            "begin the approved action. End with the action visibly in progress."
        )
    elif part_index == part_count - 1:
        progression = (
            "Final continuation segment: preserve the same setting, subject identities, clothing, "
            "props and screen direction; complete the same action and show its immediate result."
        )
    else:
        progression = (
            "Middle continuation segment: continue the same physical action without resetting it; "
            "preserve subject identity, clothing, props, lighting and screen direction."
        )

    parts = [
        "AGNES VIDEO SHOT BRIEF — FOLLOW THE APPROVED STORY, DO NOT REWRITE IT.",
        "Generate one continuous moving-video shot, not a still, slideshow, montage, illustration "
        "or puppet animation. This is silent visual footage; Mythveil adds the approved narration, "
        "dialogue audio, music, sound effects and word-synchronised captions later.",
        "SOURCE FRAME: portrait 3:4. Compose specifically for a later 9:16 vertical crop. "
        "Keep every face, essential prop and the complete action inside the central safe area; "
        "do not place story-critical content near the top, bottom or side edges.",
        "SETTING / TIME / PLACE: " + str(setting)[:520],
        "SCENE PURPOSE: " + str(beat)[:320],
        "VISIBLE ACTION: " + str(action)[:520]
        + ". Show a readable physical action with a clear starting pose, movement and end state. "
          "Do not replace the action with a vague mood shot.",
        "NARRATION CONTEXT (visual guidance only; never render words or subtitles): " + narration,
        "SUBJECT IDENTITY AND CONTINUITY: "
        + (" | ".join(cast) if cast else "Use only the subjects explicitly described by the approved story; do not add a new lead character."),
        "IMPORTANT PROPS: " + (", ".join(prop_lines) if prop_lines else "Only props required by the described action."),
        "MOOD: " + str(visual.get("mood") or plan_scene.get("mood") or "clear, story-appropriate atmosphere")[:140],
        "VISUAL LANGUAGE: " + str(style)[:240],
        "CAMERA: " + str(camera)[:180] + "; movement: " + str(camera_move)[:180]
        + ". Keep the action visible and the camera movement motivated, smooth and restrained.",
        "LIGHTING: " + (json.dumps(lighting, ensure_ascii=False)[:300] if lighting else "Natural, readable lighting that suits the setting and time of day."),
        "COMPOSITION: " + (json.dumps(composition, ensure_ascii=False)[:300] if composition else "Clear foreground, subject and background separation; avoid clutter."),
        progression,
        "PHYSICAL COHERENCE: natural body mechanics, stable anatomy, consistent scale, believable "
        "contact with props and environment, no teleporting, melting, duplicated limbs or sudden "
        "appearance/disappearance of objects.",
        "CONTINUITY: preserve the exact described character appearance, clothing, location, time, "
        "weather, prop positions and screen direction. Do not introduce new characters, objects, "
        "events, locations or plot twists.",
        "ONE SHOT ONLY: no internal cuts, transitions, time jumps, split screens or camera teleportation.",
        "NO GENERATED AUDIO OR TEXT: no spoken audio, soundtrack, music, captions, subtitles, "
        "letters, signs, logos, watermarks, borders or interface elements."
    ]
    return "\n".join(parts)[:4900]

def _record_queue_event(*args, **kwargs):
    """Telemetry must never turn a valid/accepted render into a pipeline failure."""
    try:
        agnes_queue_monitor.record_event(*args, **kwargs)
    except Exception:
        pass


def _create_task(prompt, seconds, key, queue_timeout=None, on_queue_wait=None):
    deadline = (None if queue_timeout is None
                else time.monotonic() + max(1, int(queue_timeout)))
    attempt = 0
    payload = {
        "model": MODEL, "prompt": prompt, "mode": "text",
        "seconds": str(max(4, min(12, int(seconds)))),
        "size": "720P", "aspect_ratio": "3:4",
    }
    while deadline is None or time.monotonic() < deadline:
        started = time.monotonic()
        try:
            video_id = _video_id(_json_request("POST", API_BASE + "/v1/videos", key, payload, 90))
            _record_queue_event(
                "accepted", MODEL, int(seconds), time.monotonic() - started
            )
            return video_id
        except AgnesAPIError as exc:
            # Retry only explicit queue-full rejections and 429 rate limits.
            # Ambiguous POST outcomes are never submitted twice.
            if exc.retryable_rejection:
                outcome = "queue_full"
            elif exc.status == 429:
                outcome = "rate_limited"
            else:
                outcome = "ambiguous" if exc.status in {None, 503} else "failed"
            _record_queue_event(
                outcome, MODEL, int(seconds), time.monotonic() - started,
                error_code=str(exc.status or type(exc).__name__)
            )
            if exc.status != 429 and not exc.retryable_rejection:
                if exc.status in {None, 503}:
                    raise AgnesAPIError(
                        "Agnes submission outcome is unknown; automatic resubmission "
                        "was stopped to prevent duplicate video tasks. Reconcile provider "
                        "task history before retrying this clip.",
                        exc.status
                    ) from None
                raise
            attempt += 1
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                break
            delay = agnes_queue_monitor.retry_delay(attempt, exc.retry_after)
            if callable(on_queue_wait):
                on_queue_wait(attempt, delay, exc)
            time.sleep(delay if remaining is None else min(delay, remaining))
    raise AgnesAPIError(
        "Agnes video queue remained unavailable for " + str(int(queue_timeout))
        + " seconds; no task ID was returned.",
        503, retryable_rejection=True
    )


def _poll_task(video_id, key, poll_timeout=None):
    deadline = (None if poll_timeout is None
                else time.monotonic() + max(1, int(poll_timeout)))
    attempt = 0
    url = API_BASE + "/agnesapi?" + urllib.parse.urlencode({
        "video_id": video_id, "model_name": MODEL
    })
    while deadline is None or time.monotonic() < deadline:
        try:
            result = _json_request("GET", url, key, timeout=60)
        except AgnesAPIError as exc:
            if exc.status not in {408, 429, 500, 502, 503, 504, 520, 522, 524, None}:
                raise
            attempt += 1
            time.sleep(max(exc.retry_after, min(120, 10 * (2 ** min(attempt, 3)))))
            continue
        status = str(result.get("status", "")).casefold()
        if status in {"completed", "complete", "succeeded", "success"}:
            return _result_url(result)
        if status in {"failed", "error", "cancelled"}:
            reason = str(result.get("error") or result.get("message") or "generation failed")
            raise RuntimeError("Agnes video task failed: " + reason[:700])
        time.sleep(30)
    raise TimeoutError("Agnes video task exceeded its configured polling window.")


def _download(url, target):
    request = urllib.request.Request(url, headers={"User-Agent": "Mythveil/AgnesRenderer"})
    temporary = target.with_suffix(target.suffix + ".part")
    total = 0
    try:
        with urllib.request.urlopen(request, timeout=120) as response, temporary.open("wb") as output:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_DOWNLOAD_BYTES:
                    raise RuntimeError("Agnes clip exceeded the 180 MB download limit.")
                output.write(chunk)
        if total < 20_000:
            raise RuntimeError("Agnes clip download was empty or incomplete.")
        temporary.replace(target)
    finally:
        if temporary.exists():
            temporary.unlink()


def _probe(path):
    result = subprocess.run(
        [os.environ.get("MYTHVEIL_FFPROBE", "ffprobe"), "-v", "error",
         "-show_entries", "stream=codec_type,codec_name,width,height,r_frame_rate",
         "-show_entries", "format=duration", "-of", "json", str(path)],
        check=True, capture_output=True, text=True, timeout=90
    )
    return json.loads(result.stdout)


def _normalise_clip(source, target, requested, duration, ffmpeg):
    speed = float(duration) / float(requested)
    # Request 3:4 upstream to avoid Agnes 2.5 Flash 9:16 rotation defect.
    # Keep the full source frame over a blurred 9:16 fill; never center-crop story details.
    video_filter = (
        f"[0:v]setpts=PTS*{speed:.9f},split=2[bg][fg];"
        "[bg]scale=1080:1920:force_original_aspect_ratio=increase,"
        "crop=1080:1920,gblur=sigma=28:steps=2[background];"
        "[fg]scale=1080:1440:force_original_aspect_ratio=decrease,"
        "setsar=1[foreground];"
        "[background][foreground]overlay=(W-w)/2:(H-h)/2,"
        "fps=24,setsar=1,format=yuv420p[v]"
    )
    subprocess.run(
        [ffmpeg, "-y", "-hide_banner", "-loglevel", "error", "-i", str(source),
         "-an", "-filter_complex", video_filter, "-map", "[v]", "-t", f"{duration:.6f}",
         "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
         "-pix_fmt", "yuv420p", "-r", str(FPS), "-movflags", "+faststart", str(target)],
        check=True, timeout=900, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
    )
    if not target.is_file() or target.stat().st_size < 20_000:
        raise RuntimeError("Normalized Agnes scene clip failed validation.")



def render_agnes_workflow_clips(job_id, workflow, script, plan, render_dir, stage_callback=None):
    """Generate only the moving-video scene clips for independent How/What If/Why jobs.

    The caller owns narration, mix, subtitles, final mux, validation and review.
    This adapter deliberately has no OSATURA fallback.
    """
    workflow = str(workflow).strip().casefold()
    validate_subtitle_contract()
    if workflow not in {"how", "whatif", "why"}:
        raise ValueError("Agnes workflow adapter accepts How, What If or Why only.")
    settings = load_agnes_settings()
    key = settings["api_key"]
    if not key:
        raise RuntimeError(
            "Agnes is required for " + workflow.title()
            + " but no API key is configured. Set MYTHVEIL_AGNES_API_KEY "
              "in the Mythveil service environment; no OSATURA fallback is permitted."
        )
    scenes = script.get("scenes")
    plan_scenes = plan.get("scenes")
    if not isinstance(scenes, list) or not scenes or not isinstance(plan_scenes, list):
        raise ValueError("Approved " + workflow + " script has no valid scene plan.")
    if len(scenes) != len(plan_scenes):
        raise ValueError("Agnes " + workflow + " scene plan does not match its approved script.")
    durations = [float(item.get("duration_seconds", 0) or 0) for item in plan_scenes]
    if any(not math.isfinite(value) or value <= 0 for value in durations):
        raise ValueError("Agnes " + workflow + " scene durations must be positive.")
    update_stage = stage_callback or set_stage
    work_dir = Path(render_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    ffmpeg = os.environ.get("MYTHVEIL_FFMPEG", "ffmpeg")
    clips = []
    total_parts = sum(len(_split_scene_duration(value)) for value in durations)
    part_number = 0
    for scene_index, (scene, plan_scene, scene_duration) in enumerate(
        zip(scenes, plan_scenes, durations), 1
    ):
        parts = _split_scene_duration(scene_duration)
        for part_index, target_duration in enumerate(parts):
            part_number += 1
            normalized = work_dir / (
                f"{workflow}_scene_{scene_index:02d}_part_{part_index:02d}.mp4"
            )
            raw = work_dir / (
                f"raw_{workflow}_scene_{scene_index:02d}_part_{part_index:02d}.mp4"
            )
            if normalized.is_file() and not normalized.is_symlink() and normalized.stat().st_size >= 20_000:
                try:
                    cached = _probe(normalized)
                    video = next((x for x in cached.get("streams", [])
                                  if x.get("codec_type") == "video"), None)
                    actual = float(cached.get("format", {}).get("duration", 0) or 0)
                    if (video and video.get("width") == WIDTH and video.get("height") == HEIGHT
                            and abs(actual - target_duration) <= 0.75):
                        clips.append(normalized)
                        continue
                except Exception:
                    pass
                normalized.unlink(missing_ok=True)
            direction = scene.get("visual_direction")
            direction = direction if isinstance(direction, dict) else {}
            camera = direction.get("camera")
            camera = camera if isinstance(camera, dict) else {"shot": str(camera or "cinematic medium shot")}
            subjects = direction.get("subjects")
            subjects = subjects if isinstance(subjects, list) else []
            visual = {
                "setting": scene.get("environment", ""),
                "action": scene.get("story_action", ""),
                "mood": scene.get("mood", "clear, story-appropriate cinematic atmosphere"),
                "camera": camera,
                "characters": [
                    {"name": item.get("id", item.get("kind", "subject")),
                     "design": item.get("description", ""),
                     "action": item.get("action", "")}
                    for item in subjects if isinstance(item, dict)
                ],
                "props": scene.get("background_props", []),
            }
            prompt_scene = {
                "visual": visual,
                "beat": scene.get("beat", ""),
                "narration_segment": scene.get("narration_segment", ""),
            }
            prompt_plan = {
                "environment": scene.get("environment", ""),
                "story_action": scene.get("story_action", ""),
                "mood": scene.get("mood", ""),
                "visual_style": direction.get("visual_language", "cinematic story-driven visual realism"),
                "camera": camera.get("shot", "cinematic medium shot"),
                "camera_move": camera.get("move", "subtle cinematic movement"),
            }
            prompt = _scene_prompt(prompt_scene, prompt_plan, part_index, len(parts))
            requested = max(4, min(12, int(round(target_duration))))
            update_stage(job_id, "render", "running",
                          f"Agnes {workflow.title()} generation {part_number}/{total_parts}: "
                          f"scene {scene_index}, shot {part_index + 1}/{len(parts)}.")
            video_id = _submit_or_resume_task(
                work_dir, normalized.name, prompt, requested, key, job_id
            )
            try:
                url = _poll_task(video_id, key)
                _download(url, raw)
                _normalise_clip(raw, normalized, requested, target_duration, ffmpeg)
            except Exception as exc:
                _update_task_record(
                    work_dir, normalized.name, status="task_error",
                    error_type=type(exc).__name__, error=str(exc)[:500],
                    updated_at=time.time(),
                )
                raise
            raw.unlink(missing_ok=True)
            _update_task_record(
                work_dir, normalized.name, status="complete",
                completed_at=time.time(), updated_at=time.time(),
            )
            clips.append(normalized)
    concat = work_dir / (workflow + "_agnes_concat.txt")
    concat.write_text(
        "".join("file '" + clip.as_posix().replace("'", "'\\\\''") + "'" + chr(10)
                for clip in clips), encoding="utf-8"
    )
    if len(clips) != total_parts or not clips:
        raise RuntimeError("Agnes " + workflow + " did not produce every planned clip.")
    return concat

def _quarantine(path, folder):
    if path.is_symlink():
        raise PermissionError("Existing render artifact is a symbolic link.")
    if not path.exists():
        return
    quarantine = folder / "recovery_quarantine"
    quarantine.mkdir(parents=True, exist_ok=True)
    destination = quarantine / (path.name + ".recovery")
    index = 1
    while destination.exists():
        destination = quarantine / (path.name + ".recovery." + str(index))
        index += 1
    path.replace(destination)


def render_agnes_video(job_id):
    """Render Creator scenes with free Agnes Flash, preserving Mythveil audio."""
    require_approval(job_id, "idea")
    settings = load_agnes_settings()
    key = settings["api_key"]
    if not key:
        message = ("Agnes provider selected but no key is configured. Set MYTHVEIL_AGNES_API_KEY "
                   "in the mythveil-creator service environment; never put it in Git or job files.")
        fail_job(job_id, "render", message)
        raise RuntimeError(message)
    if os.environ.get("MYTHVEIL_AGNES_MODEL", MODEL) != MODEL:
        raise ValueError("Only the free Agnes Video 2.5 Flash model is enabled in this Mythveil adapter.")

    script = read_script(job_id)
    folder = job_dir(job_id)
    plan_path = folder / "script" / "animation_2d.json"
    if not plan_path.is_file():
        from pipeline.animation_2d import build_animation_plan
        build_animation_plan(job_id)
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    script_path = folder / "script" / "script.json"
    if plan.get("source_script_sha256") != hashlib.sha256(script_path.read_bytes()).hexdigest():
        raise ValueError("Agnes render plan no longer matches the approved script.")
    scenes = plan.get("scenes")
    if not isinstance(scenes, list) or len(scenes) != len(script.get("scenes", [])) or not scenes:
        raise ValueError("Agnes render plan and approved script scenes do not match.")

    audio = folder / "audio" / "narration.wav"
    timeline = folder / "audio" / "audio_timeline.json"
    if not audio.is_file() or not timeline.is_file():
        raise FileNotFoundError("Approved Mythveil narration WAV and measured timeline are required.")
    timeline_data = json.loads(timeline.read_text(encoding="utf-8"))
    duration = float(timeline_data.get("duration_seconds", 0))
    scene_durations = [float(item.get("duration_seconds", 0)) for item in scenes]
    if duration <= 0 or any(value <= 0 for value in scene_durations):
        raise ValueError("Agnes render requires positive measured audio and scene durations.")
    if abs(sum(scene_durations) - duration) > 0.15:
        raise ValueError("Agnes scene durations do not match the approved narration timeline.")

    render_dir = folder / "render"
    render_dir.mkdir(parents=True, exist_ok=True)
    work_dir = render_dir / "agnes"
    work_dir.mkdir(parents=True, exist_ok=True)
    final_dir = folder / "final"
    final_dir.mkdir(parents=True, exist_ok=True)
    title = re.sub(r"[^A-Za-z0-9_-]+", "_", str(script.get("title") or "Mythveil")).strip("_")[:70] or "Mythveil"
    output = final_dir / (title + ".mp4")
    telegram_output = final_dir / (title + "_telegram.mp4")
    for path in (output, telegram_output):
        _quarantine(path, work_dir)
    if [p for p in final_dir.glob("*.mp4") if p not in (output, telegram_output)]:
        raise FileExistsError("Unexpected MP4 artifacts exist; refusing to mix separate render jobs.")

    ffmpeg = os.environ.get("MYTHVEIL_FFMPEG", "ffmpeg")
    set_stage(job_id, "render", "running",
              "Agnes free cloud video generation started; approved Mythveil narration and audio remain authoritative.")
    normalized_clips = []
    try:
        total_parts = sum(len(_split_scene_duration(value)) for value in scene_durations)
        part_number = 0
        for scene_index, (scene, plan_scene, scene_duration) in enumerate(
            zip(script["scenes"], scenes, scene_durations), 1
        ):
            parts = _split_scene_duration(scene_duration)
            for part_index, target_duration in enumerate(parts):
                part_number += 1
                normalized = work_dir / f"scene_{scene_index:02d}_part_{part_index:02d}.mp4"
                raw = work_dir / f"raw_scene_{scene_index:02d}_part_{part_index:02d}.mp4"
                if normalized.is_file() and not normalized.is_symlink() and normalized.stat().st_size >= 20_000:
                    try:
                        cached = _probe(normalized)
                        cached_video = next((x for x in cached.get("streams", []) if x.get("codec_type") == "video"), None)
                        cached_duration = float(cached.get("format", {}).get("duration", 0) or 0)
                        if (cached_video and cached_video.get("width") == WIDTH
                                and cached_video.get("height") == HEIGHT
                                and abs(cached_duration - target_duration) <= 0.75):
                            normalized_clips.append(normalized)
                            continue
                    except Exception:
                        pass
                    normalized.unlink(missing_ok=True)
                requested = max(4, min(12, int(round(target_duration))))
                prompt = _scene_prompt(scene, plan_scene, part_index, len(parts))
                set_stage(job_id, "render", "running",
                          f"Agnes generation {part_number}/{total_parts}: scene {scene_index}, shot {part_index + 1}/{len(parts)}.")
                # All Creator processes share one FIFO Agnes submission lane.
                # Hold the slot for the minimum spacing so bot processes cannot burst.
                video_id = _submit_or_resume_task(
                    work_dir, normalized.name, prompt, requested, key, job_id
                )
                try:
                    url = _poll_task(video_id, key)
                    _download(url, raw)
                    _normalise_clip(raw, normalized, requested, target_duration, ffmpeg)
                except Exception as exc:
                    _update_task_record(
                        work_dir, normalized.name, status="task_error",
                        error_type=type(exc).__name__, error=str(exc)[:500],
                        updated_at=time.time(),
                    )
                    raise
                raw.unlink(missing_ok=True)
                _update_task_record(
                    work_dir, normalized.name, status="complete",
                    completed_at=time.time(), updated_at=time.time(),
                )
                normalized_clips.append(normalized)

        concat_list = work_dir / "concat.txt"
        concat_list.write_text(
            "".join("file '" + clip.as_posix() + "'\n" for clip in normalized_clips),
            encoding="utf-8"
        )
        joined = work_dir / "joined_video.mp4"
        subprocess.run(
            [ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
             "-f", "concat", "-safe", "0", "-i", str(concat_list),
             "-c", "copy", "-movflags", "+faststart", str(joined)],
            check=True, timeout=900, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        )

        mixed_audio, _mix_info = _build_cinematic_audio_mix(
            job_id, script, audio, duration, scene_durations, render_dir, ffmpeg
        )
        subtitle_path = folder / "audio" / "narration_words.ass"
        write_word_subtitles(timeline, subtitle_path, expected_text=script.get("narration"), audio_duration=duration)
        subtitle_srt = folder / "audio" / "narration_words.srt"
        write_srt_subtitles(timeline, subtitle_srt, expected_text=script.get("narration"), audio_duration=duration)
        video_filter = word_subtitle_video_filter(subtitle_path)
        subprocess.run(
            [ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
             "-i", str(joined), "-i", str(mixed_audio),
             "-map", "0:v:0", "-map", "1:a:0", "-vf", video_filter,
             "-c:v", "libx264", "-preset", "veryfast", "-crf", "20",
             "-pix_fmt", "yuv420p", "-r", str(FPS),
             "-c:a", "aac", "-b:a", "192k", "-t", f"{duration:.3f}",
             "-movflags", "+faststart", str(output)],
            check=True, timeout=1800, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        )
        info = _probe(output)
        video = next((x for x in info.get("streams", []) if x.get("codec_type") == "video"), None)
        audio_stream = next((x for x in info.get("streams", []) if x.get("codec_type") == "audio"), None)
        actual = float(info.get("format", {}).get("duration", 0) or 0)
        from pipeline.niche_config import MAX_SHORTS_DURATION_SECONDS
        if (not video or video.get("codec_name") != "h264"
            or video.get("width") != WIDTH or video.get("height") != HEIGHT
            or video.get("r_frame_rate") != "24/1"
            or not audio_stream or audio_stream.get("codec_name") != "aac"
            or abs(actual - duration) > 0.75 or actual > MAX_SHORTS_DURATION_SECONDS
            or output.stat().st_size < 20_000):
            raise RuntimeError("Agnes final MP4 failed H.264/AAC, 1080x1920, 24 FPS or duration validation.")

        bitrate = max(350_000, min(4_000_000, int((46_000_000 * 8 / duration) - 128_000)))
        subprocess.run(
            [ffmpeg, "-y", "-hide_banner", "-loglevel", "error", "-i", str(output),
             "-map", "0:v:0", "-map", "0:a:0", "-c:v", "libx264", "-preset", "veryfast",
             "-b:v", str(bitrate), "-maxrate", str(int(bitrate * 1.1)),
             "-bufsize", str(bitrate * 2), "-pix_fmt", "yuv420p", "-r", str(FPS),
             "-c:a", "aac", "-b:a", "96k", "-ac", "2", "-movflags", "+faststart",
             str(telegram_output)],
            check=True, timeout=1800, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
        )
        telegram_info = _probe(telegram_output)
        telegram_video = next((x for x in telegram_info.get("streams", []) if x.get("codec_type") == "video"), None)
        telegram_audio = next((x for x in telegram_info.get("streams", []) if x.get("codec_type") == "audio"), None)
        telegram_duration = float(telegram_info.get("format", {}).get("duration", 0) or 0)
        if (not telegram_video or telegram_video.get("codec_name") != "h264"
            or telegram_video.get("width") != WIDTH or telegram_video.get("height") != HEIGHT
            or not telegram_audio or telegram_audio.get("codec_name") != "aac"
            or abs(telegram_duration - actual) > 0.75
            or telegram_output.stat().st_size > 48_000_000):
            _quarantine(telegram_output, work_dir)
            raise RuntimeError("Agnes Telegram export failed MP4, duration or 48 MB validation.")

        job = load_job(job_id)
        outputs = job.setdefault("outputs", {})
        outputs["video"] = str(output)
        outputs["telegram_video"] = str(telegram_output)
        outputs["telegram_video_bytes"] = telegram_output.stat().st_size
        outputs["subtitles"] = str(subtitle_path)
        outputs["subtitle_sidecar"] = str(subtitle_srt)
        outputs["subtitle_word_count"] = len(__import__("pipeline.subtitle_engine", fromlist=["word_events_from_timeline"]).word_events_from_timeline(timeline, expected_text=script.get("narration"), audio_duration=duration))
        outputs["subtitles_burned_in"] = True
        outputs["narration_timeline"] = str(timeline)
        outputs["renderer"] = "agnes-video-2.5-flash-cloud"
        outputs["animation_style"] = "agnes_cinematic_ai_video"
        outputs["video_resolution"] = f"{WIDTH}x{HEIGHT}"
        outputs["frame_rate"] = FPS
        outputs["agnes_model"] = MODEL
        outputs["agnes_clip_count"] = len(normalized_clips)
        outputs["agnes_requested_seconds"] = round(sum(
            max(4, min(12, int(round(value))))
            for scene_duration in scene_durations
            for value in _split_scene_duration(scene_duration)
        ), 3)
        outputs["video_provider_snapshot"] = "agnes"
        save_job(job)
        set_stage(job_id, "render", "complete",
                  "Agnes scene clips assembled; narration, SFX, music, captions and both MP4 exports validated. No upload started.")
        return output
    except Exception as exc:
        fail_job(job_id, "render", f"{type(exc).__name__}: {exc}")
        raise
