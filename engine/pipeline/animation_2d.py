"""Versioned story-driven animation plan and pose interpolation."""
from __future__ import annotations

import hashlib
import json
import re

from pipeline.approvals import require_approval
from production_modes import CF, AN
from pipeline.production import read_script, _validated_dialogue_lines
from pipeline.state import job_dir, load_job, save_job

SCHEMA_VERSION = 1
FRAME_RATE_CF = 30
FRAME_RATE_AN = 24
ASPECT_RATIO = "9:16"
SAFE_FRAME = {"left": 0.12, "right": 0.88, "top": 0.07, "bottom": 0.93}
POSITIONS = {"left": 0.27, "center": 0.50, "right": 0.73}


def _pose(action):
    words = str(action).casefold()
    rules = (
        (r"\b(run|runs|running|sprint|sprints|sprinting|chase|chases|chasing|flee|flees|fleeing)\b", "run"),
        (r"\b(walk|walks|walking|approach|approaches|approaching|enter|enters|entering|exit|exits|exiting|follow|follows|following|retreat|retreats|retreating)\b", "walk"),
        (r"\b(reach|reaches|reaching|grab|grabs|grabbing|take|takes|taking|touch|touches|touching|open|opens|opening|pull|pulls|pulling|push|pushes|pushing|hand|hands|carry|carries|carrying)\b", "reach"),
        (r"\b(point|points|pointing|signal|signals|signaling|gesture|gestures|warn|warns|warning)\b", "point"),
        (r"\b(crouch|crouches|kneel|kneels|kneeling|hide|hides|hiding|duck|ducks|bend|bends|bending)\b", "crouch"),
        (r"\b(fall|falls|falling|stumble|stumbles|startle|startles|shock|shocks|recoil|recoils|flinch|flinches)\b", "recoil"),
        (r"\b(celebrate|celebrates|cheer|cheers|wave|waves|waving|jump|jumps|jumping)\b", "celebrate"),
        (r"\b(speak|speaks|speaking|talk|talks|says|reply|replies|whisper|whispers|shout|shouts)\b", "speak"),
        (r"\b(turn|turns|turning|look|looks|looking|glance|glances|watch|watches|listen|listens)\b", "turn"),
        (r"\b(sit|wait)\b", "sit"),
    )
    for pattern, value in rules:
        if re.search(pattern, words):
            return value
    return "neutral"


def _character(raw, scene_number):
    if not isinstance(raw, dict):
        raise ValueError(f"Scene {scene_number}: invalid character record.")
    cid = str(raw.get("character_id", "")).strip()
    name = str(raw.get("name", "")).strip()
    design = str(raw.get("design", "")).strip()
    voice_profile = str(raw.get("voice_profile", "")).strip().casefold()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid) or not name or len(design) < 35:
        raise ValueError(f"Scene {scene_number}: character identity/design is incomplete.")
    if voice_profile not in ("female", "male"):
        raise ValueError(f"Scene {scene_number}: character voice profile is missing.")
    return {
        "character_id": cid,
        "name": name[:80],
        "design": design[:1200],
        "voice_profile": voice_profile,
        "fictional_humanoid": True,
        "full_body_visibility": True,
    }


def _facing_angle(action, current, index):
    words = str(action).casefold()
    if re.search(r"\b(front|forward|toward camera|towards camera)\b", words):
        return 0.0
    if re.search(r"\b(back|away|behind|turns around|faces away)\b", words):
        return 180.0
    left = bool(re.search(r"\b(left|counterclockwise)\b", words))
    right = bool(re.search(r"\b(right|clockwise)\b", words))
    if re.search(r"\b(profile|sideways|side view)\b", words):
        return -90.0 if left or (not right and current < 0) else 90.0
    if re.search(r"\b(three.?quarter|three quarter)\b", words):
        return -45.0 if left or (not right and current < 0) else 45.0
    if re.search(r"\b(turn|turns|turning|rotate|rotates|rotating|face|faces|look|looks|looking|glance|glances|watch|watches|listen|listens)\b", words):
        if left:
            return -90.0
        if right:
            return 90.0
        return 90.0 if abs(current) < 45.0 else (180.0 if abs(current) < 135.0 else 0.0)
    pose = _pose(action)
    if pose in ("walk", "run"):
        return -90.0 if "left" in words else 90.0
    if pose in ("reach", "point", "interact"):
        return -45.0 if "left" in words else 45.0
    if pose in ("recoil", "crouch"):
        return -45.0 if "left" in words else 45.0
    if pose == "celebrate":
        return 0.0
    return current

def _track(character, scene_number, speaking_intervals=None):
    position = POSITIONS.get(character.get("position"), 0.50)
    timeline = character.get("timeline", [])
    facing_angle = 0.0
    keyframes = [{"t": 0.0, "pose": "neutral", "action": "settle",
                  "x": position, "y": 0.76, "scale": 1.0,
                  "facing_angle": facing_angle}]
    for index, item in enumerate(timeline):
        action = item["action"]
        start, end = float(item["start"]), float(item["end"])
        pose = _pose(action)
        target_facing = _facing_angle(action, facing_angle, index)
        shift = 0.0
        explicit_left = bool(re.search(r"\b(left|leftward|to the left)\b", action.casefold()))
        explicit_right = bool(re.search(r"\b(right|rightward|to the right)\b", action.casefold()))
        if pose in ("walk", "run"):
            distance = 0.28 if pose == "run" else 0.20
            if explicit_left:
                shift = -distance
            elif explicit_right:
                shift = distance
            else:
                shift = distance if position <= 0.5 else -distance
        # Reaching is an upper-body action; keep the actor anchored in place.
        x = max(0.18, min(0.82, position + shift))
        keyframes.append({
            "t": start, "pose": pose, "action": action[:180],
            "x": position, "y": 0.76, "scale": 1.0,
            "facing_angle": facing_angle
        })
        keyframes.append({
            "t": end, "pose": pose, "action": action[:180],
            "x": x, "y": 0.76, "scale": 1.0,
            "facing_angle": target_facing
        })
        position = x
        facing_angle = target_facing
    compact = []
    for frame in sorted(keyframes, key=lambda x: x["t"]):
        if compact and abs(compact[-1]["t"] - frame["t"]) < 1e-8:
            compact[-1] = frame
        else:
            compact.append(frame)
    if compact[-1]["t"] < 1.0:
        compact.append({**compact[-1], "t": 1.0})
    return {
        "character_id": character["character_id"],
        "scene_index": scene_number,
        "expression": str(character.get("expression", "neutral"))[:40],
        "action": str(character.get("action", ""))[:220],
        "speaking_intervals": speaking_intervals or [],
        "keyframes": compact,
    }

def _dialogue_intervals(scene, audio_segments=None, scene_start=0.0, scene_duration=1.0):
    """Use measured audio intervals when available; retain transcript fallback for legacy jobs."""
    intervals = {}
    if audio_segments is not None:
        for item in audio_segments:
            speaker_id = item.get("speaker_id")
            if not speaker_id:
                continue
            start = (float(item["start_seconds"]) - scene_start) / max(0.001, scene_duration)
            end = (float(item["end_seconds"]) - scene_start) / max(0.001, scene_duration)
            intervals.setdefault(str(speaker_id), []).append({
                "start": max(0.0, min(1.0, start)),
                "end": max(0.0, min(1.0, end)),
            })
        return intervals

    segment = str(scene.get("narration_segment", ""))
    dialogue = _validated_dialogue_lines(scene)
    total_words = max(1, len(re.findall(r"\S+", segment)))
    cursor = 0
    for line in dialogue:
        if not isinstance(line, dict):
            raise ValueError("Dialogue lines must be objects.")
        speaker_id = str(line.get("speaker_id", "")).strip()
        spoken = str(line.get("text", "")).strip()
        if not speaker_id or not spoken:
            raise ValueError("Dialogue timing requires a speaker and spoken text.")
        match = re.compile(re.escape(spoken), re.IGNORECASE).search(segment, cursor)
        if not match:
            raise ValueError("Dialogue timing could not locate a line in transcript order.")
        start = len(segment[:match.start()].split()) / total_words
        end = len(segment[:match.end()].split()) / total_words
        intervals.setdefault(speaker_id, []).append({
            "start": max(0.0, min(1.0, start)),
            "end": max(0.0, min(1.0, end)),
        })
        cursor = match.end()
    return intervals

def _compile_motion_timeline(visual, props, scene_number):
    supplied = visual.get("motion_timeline")
    if isinstance(supplied, dict) and supplied.get("schema_version") == 1:
        return supplied
    action = str(visual.get("action", ""))
    setting = str(visual.get("setting", ""))
    environment = [
        {"start": 0.0, "end": 0.5, "action": f"{setting} atmosphere shifts as {action}"},
        {"start": 0.5, "end": 1.0, "action": f"{setting} atmosphere reacts to the next story beat"},
    ]
    prop_tracks = []
    for index, raw in enumerate(props):
        name = str(raw)[:180]
        prop_id = re.sub(r"[^a-z0-9]+", "_", name.casefold()).strip("_")[:48]
        if not prop_id:
            prop_id = f"prop_{scene_number}_{index+1}"
        prop_tracks.append({
            "prop_id": prop_id,
            "name": name,
            "timeline": [
                {"start": 0.0, "end": 0.5, "action": f"{name} responds to the scene as {action}"},
                {"start": 0.5, "end": 1.0, "action": f"{name} completes its story action"},
            ]
        })
    return {"schema_version": 1, "environment": environment, "props": prop_tracks}


def build_animation_plan(job_id):
    """Create a frozen, versioned animation plan from the approved story."""
    require_approval(job_id, "idea")
    job = load_job(job_id)
    from pipeline.niche_config import resolve_production_mode
    mode = resolve_production_mode(job)
    # Shared story/timing handoff; only output cadence is renderer-specific.
    frame_rate = FRAME_RATE_CF if mode == CF else FRAME_RATE_AN
    script = read_script(job_id)
    source = job_dir(job_id) / "script" / "script.json"
    source_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    scenes = script.get("scenes")
    if not isinstance(scenes, list) or not scenes:
        raise ValueError("Approved script contains no scenes.")

    registry, compiled = {}, []
    audio_segments = None
    scene_starts = []
    if True:
        timeline_path = job_dir(job_id) / "audio" / "audio_timeline.json"
        if not timeline_path.is_file():
            raise FileNotFoundError("Measured audio timeline is required for exact dialogue lip-sync.")
        timeline_data = json.loads(timeline_path.read_text(encoding="utf-8"))
        if timeline_data.get("schema_version") not in {1, 2, 3} or not isinstance(timeline_data.get("segments"), list):
            raise ValueError("Audio timeline schema is invalid.")
        audio_segments = timeline_data["segments"]
        durations = []
        cursor = 0.0
        for scene_index, scene in enumerate(scenes):
            entries = [x for x in audio_segments if int(x.get("scene_index", -1)) == scene_index]
            if not entries:
                raise ValueError(f"Scene {scene_index + 1} has no measured audio segments.")
            scene_start = min(float(x["start_seconds"]) for x in entries)
            scene_end = max(float(x["end_seconds"]) + float(x.get("pause_after_seconds", 0))
                            for x in entries)
            if abs(scene_start - cursor) > 0.08:
                raise ValueError("Audio timeline contains an unexpected scene gap or overlap.")
            scene_starts.append(scene_start)
            durations.append(round(scene_end - scene_start, 6))
            cursor = scene_end
        duration = round(sum(durations), 6)
        from pipeline.niche_config import validate_story_audio_duration
        duration = validate_story_audio_duration(duration, job)
    else:
        weights = [max(1, len(str(s.get("narration_segment", "")).split())) for s in scenes]
        total = sum(weights)
        duration = int(job.get("target_duration_seconds") or 75)
        if duration <= 0:
            raise ValueError("Invalid target duration.")
        durations = [round(duration * weight / total, 3) for weight in weights]
        durations[-1] = round(duration - sum(durations[:-1]), 3)
        cursor = 0.0
        for seconds in durations:
            scene_starts.append(cursor)
            cursor += seconds

    for scene_index, (scene, seconds) in enumerate(zip(scenes, durations)):
        number = scene_index + 1
        visual = scene.get("visual")
        if not isinstance(visual, dict):
            raise ValueError(f"Scene {number} has no structured visual plan.")
        setting = str(visual.get("setting", "")).strip()
        characters = visual.get("characters", [])
        props = visual.get("props", [])
        if not setting or not isinstance(characters, list):
            raise ValueError(f"Scene {number} needs an environment and a character list.")
        if not isinstance(props, list):
            raise ValueError(f"Scene {number} props must be a list.")
        from pipeline.story_visual_director import compile_story_visual_plan
        visual_direction = compile_story_visual_plan(visual, number)
        raw_camera = visual.get("camera", {})
        if isinstance(raw_camera, str):
            raw_camera = {"shot": raw_camera}
        if isinstance(raw_camera, dict):
            # Preserve the complete shot/keyframe contract for the Stickmen scene director.
            visual_direction["camera"] = raw_camera
        raw_visual_motion = visual.get("motion_timeline", {})
        if isinstance(raw_visual_motion, dict):
            visual_direction["motion_timeline"] = raw_visual_motion
        subject_context = "; ".join(
            item["kind"] + ": " + item["description"]
            for item in visual_direction["subjects"]
        )
        if subject_context:
            setting = setting + ". Story subjects: " + subject_context
        local = []
        scene_audio = ([x for x in audio_segments if int(x.get("scene_index", -1)) == scene_index]
                       if audio_segments is not None else None)
        dialogue_intervals = _dialogue_intervals(
            scene, scene_audio, scene_starts[scene_index], seconds
        )
        for raw in characters:
            char = _character(raw, number)
            prior = registry.get(char["character_id"])
            if prior and (prior["design"] != char["design"]
                          or prior["voice_profile"] != char["voice_profile"]):
                raise ValueError(f"Character design or voice profile changed between scenes: {char['character_id']}")
            registry.setdefault(char["character_id"], char)
            local.append(_track(raw, number, dialogue_intervals.get(char["character_id"], [])))
        artwork_path = job_dir(job_id) / "images" / f"scene_{number:02d}.png"
        has_artwork = artwork_path.is_file() and not artwork_path.is_symlink()
        dialogue_lines = []
        for line in scene.get("dialogue", []) or []:
            speaker_id = str(line.get("speaker_id", "")).strip()
            spoken_text = str(line.get("text", "")).strip()
            matches = [
                item for item in (scene_audio or [])
                if str(item.get("speaker_id", "")).strip() == speaker_id
                and re.sub(r"\s+", " ", str(item.get("text", "")).strip()).casefold()
                    == re.sub(r"\s+", " ", spoken_text).casefold()
            ]
            if not matches:
                raise ValueError(
                    f"Scene {number}: measured audio is missing dialogue for speaker '{speaker_id}'."
                )
            dialogue_start = min(float(item["start_seconds"]) for item in matches)
            dialogue_end = max(float(item["end_seconds"]) for item in matches)
            dialogue_lines.append({
                "speaker_id": speaker_id,
                "text": spoken_text[:500],
                "start": max(0.0, min(1.0, (dialogue_start - scene_starts[scene_index]) / max(0.001, seconds))),
                "end": max(0.0, min(1.0, (dialogue_end - scene_starts[scene_index]) / max(0.001, seconds))),
            })
        compiled.append({
            "scene_id": f"scene_{number:02d}",
            "dialogue_lines": dialogue_lines,
            "duration_seconds": seconds,
            "frame_count": max(1, round(seconds * frame_rate)),
            "environment": setting[:500],
            "mood": str(visual.get("mood", "story-led"))[:80],
            "story_action": str(visual.get("action", scene.get("beat", "")))[:300],
            "background_props": [str(x)[:180] for x in props[:8]],
            "motion_timeline": _compile_motion_timeline(visual, props[:8], number),
            "background_plate": str(artwork_path) if has_artwork else None,
            "background_source": "stickmen_procedural_environment",
            "camera": visual_direction["shot"],
            "visual_direction": visual_direction,
            "visual_style": visual_direction["visual_language"],
            "camera_move": visual_direction["camera_move"],
            "character_tracks": local,
            "motion_required": True,
        })

    plan = {
        "animation_schema_version": SCHEMA_VERSION,
        "job_id": job_id,
        "visual_engine": "stickmen_style_native_scene_animation",
        "render_mode": "procedural_stickman_character_actions_and_story_environments",
        "frame_rate": frame_rate,
        "aspect_ratio": ASPECT_RATIO,
        "safe_frame": SAFE_FRAME,
        "source_script_sha256": source_hash,
        "character_registry": list(registry.values()),
        "director_schema_version": 1,
        "scenes": compiled,
    }
    target = job_dir(job_id) / "script" / "animation_2d.json"
    if target.exists():
        raise FileExistsError("Animation plan already exists; refusing overwrite.")
    target.write_text(json.dumps(plan, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    job.setdefault("outputs", {})["animation_2d_plan"] = str(target)
    job["outputs"]["visual_engine"] = plan["visual_engine"]
    save_job(job)
    return target


def sample_keyframes(track, frame_index, frame_count):
    """Smoothly interpolate numeric pose properties for a single output frame."""
    if frame_count < 1 or not 0 <= frame_index < frame_count:
        raise ValueError("Frame index is outside the scene.")
    frames = track.get("keyframes", [])
    if len(frames) < 2:
        raise ValueError("A track needs connected keyframes.")
    t = 0.0 if frame_count == 1 else frame_index / (frame_count - 1)
    left, right = frames[0], frames[-1]
    for a, b in zip(frames, frames[1:]):
        if float(a["t"]) <= t <= float(b["t"]):
            left, right = a, b
            break
    span = float(right["t"]) - float(left["t"])
    u = 1.0 if span <= 0 else max(0.0, min(1.0, (t - float(left["t"])) / span))
    # Quintic smootherstep gives zero velocity and acceleration at endpoints.
    eased = u * u * u * (u * (u * 6.0 - 15.0) + 10.0)
    sample = {"t": t, "pose": left["pose"] if eased < 0.5 else right["pose"],
              "action": left.get("action", "") if eased < 0.5 else right.get("action", "")}
    for key in ("x", "y", "scale"):
        if key in left and key in right:
            sample[key] = float(left[key]) + (float(right[key]) - float(left[key])) * eased
    if "facing_angle" in left and "facing_angle" in right:
        start_angle = float(left["facing_angle"])
        end_angle = float(right["facing_angle"])
        delta = (end_angle - start_angle + 180.0) % 360.0 - 180.0
        # At exactly 180 degrees either direction is equally short; retain
        # the authored sign so a deliberate front-to-back turn stays stable.
        if abs(abs(delta) - 180.0) < 1e-8:
            delta = end_angle - start_angle
        angle = start_angle + delta * eased
        wrapped = (angle + 180.0) % 360.0 - 180.0
        if abs(wrapped + 180.0) < 1e-8 and angle > 0.0:
            wrapped = 180.0
        sample["facing_angle"] = wrapped
    angle = sample.get("facing_angle", 0.0)
    absolute_angle = abs(angle)
    sample["facing"] = ("back" if absolute_angle >= 135 else
                        "profile_left" if absolute_angle >= 70 and angle < 0 else
                        "profile_right" if absolute_angle >= 70 else
                        "three_quarter_left" if absolute_angle >= 25 and angle < 0 else
                        "three_quarter_right" if absolute_angle >= 25 else "front")
    return sample
