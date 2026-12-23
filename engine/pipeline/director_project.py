"""B10 story-project authoring contract.

This compiles an explicit Director scene/action plan into a deterministic project
manifest. It does NOT render video or claim compatibility with the upstream B10
runtime; the hosted renderer remains a separate, fail-closed integration step.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

JOB_ID = re.compile(r"^[A-Za-z0-9_-]{3,64}$")
SLUG = re.compile(r"^[a-z0-9][a-z0-9_-]{1,47}$")
ACTION_TYPES = {
    "enter", "walk", "turn", "gesture", "reach", "pickup", "put_down",
    "handoff", "sit", "stand", "react", "look", "exit",
}
SCENE_KEYS = {"id", "duration_seconds", "location", "characters", "actions", "caption", "camera", "environment", "props"}
ACTION_KEYS = {"character", "type", "start_seconds", "end_seconds", "target", "detail", "partner"}


class DirectorProjectError(ValueError):
    """Raised when a Director scene plan is incomplete or unsafe to compile."""


def _finite_number(value: Any, label: str, minimum: float = 0.0) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DirectorProjectError(f"{label} must be a number.")
    result = float(value)
    if result < minimum or result != result or result in (float("inf"), float("-inf")):
        raise DirectorProjectError(f"{label} is outside the allowed range.")
    return result


def validate_director_plan(plan: dict) -> dict:
    """Validate a story-specific plan; never invent scenes or character actions."""
    if not isinstance(plan, dict):
        raise DirectorProjectError("Director plan must be an object.")
    if plan.get("schema_version") != 1:
        raise DirectorProjectError("Unsupported Director plan schema_version.")
    title = str(plan.get("title", "")).strip()
    premise = str(plan.get("premise", "")).strip()
    if not title or len(title) > 120 or not premise or len(premise) > 800:
        raise DirectorProjectError("A bounded title and premise are required.")
    cast = plan.get("cast")
    scenes = plan.get("scenes")
    if not isinstance(cast, list) or not 1 <= len(cast) <= 4:
        raise DirectorProjectError("Director plans require one to four named cast members.")
    if not isinstance(scenes, list) or not 1 <= len(scenes) <= 12:
        raise DirectorProjectError("Director plans require one to twelve authored scenes.")
    cast_ids = set()
    character_ids = set()
    normalized_cast = []
    for member in cast:
        if not isinstance(member, dict):
            raise DirectorProjectError("Every cast member must be an object.")
        cid = str(member.get("id", "")).strip()
        character = str(member.get("character", "")).strip()
        if not SLUG.fullmatch(cid) or not SLUG.fullmatch(character) or cid in cast_ids:
            raise DirectorProjectError("Cast IDs and character IDs must be unique safe slugs.")
        if character in character_ids:
            raise DirectorProjectError("A character asset may appear only once in the project cast.")
        cast_ids.add(cid)
        character_ids.add(character)
        normalized_cast.append({"id": cid, "character": character})
    normalized_scenes = []
    scene_ids = set()
    total = 0.0
    for scene in scenes:
        if not isinstance(scene, dict) or set(scene) - SCENE_KEYS:
            raise DirectorProjectError("Scene contains unknown fields or is not an object.")
        sid = str(scene.get("id", "")).strip()
        location = str(scene.get("location", "")).strip()
        duration = _finite_number(scene.get("duration_seconds"), "Scene duration", 0.5)
        if not SLUG.fullmatch(sid) or sid in scene_ids or not location or len(location) > 120:
            raise DirectorProjectError("Every scene needs a unique safe ID and a named location.")
        scene_ids.add(sid)
        members = scene.get("characters")
        actions = scene.get("actions")
        if not isinstance(members, list) or not members or any(x not in cast_ids for x in members):
            raise DirectorProjectError("Scene characters must reference the declared cast.")
        if len(set(members)) != len(members):
            raise DirectorProjectError("Scene character references must be unique.")
        if not isinstance(actions, list) or not actions:
            raise DirectorProjectError("Every scene needs explicit authored actions.")
        normalized_actions = []
        for action in actions:
            if not isinstance(action, dict) or set(action) - ACTION_KEYS:
                raise DirectorProjectError("Action contains unknown fields or is not an object.")
            actor = str(action.get("character", "")).strip()
            kind = str(action.get("type", "")).strip()
            start = _finite_number(action.get("start_seconds"), "Action start")
            end = _finite_number(action.get("end_seconds"), "Action end", 0.01)
            if actor not in members or kind not in ACTION_TYPES or end <= start or end > duration:
                raise DirectorProjectError("Action actor/type/timing is invalid for its scene.")
            normalized = {
                "character": actor, "type": kind,
                "start_seconds": round(start, 3), "end_seconds": round(end, 3),
            }
            for key in ("target", "detail", "partner"):
                if action.get(key) is not None:
                    value = str(action[key]).strip()
                    if not value or len(value) > 240:
                        raise DirectorProjectError(f"Action {key} must be non-empty and bounded.")
                    normalized[key] = value
            if kind == "handoff":
                if normalized.get("partner") not in members or normalized.get("partner") == actor:
                    raise DirectorProjectError("A handoff needs a different partner present in the scene.")
            elif normalized.get("partner") is not None:
                raise DirectorProjectError("Only handoff actions may declare a partner.")
            normalized_actions.append(normalized)
        caption = str(scene.get("caption", "")).strip()
        camera = str(scene.get("camera", "static")).strip()
        if camera not in {"static", "push_in", "pull_out", "pan_left", "pan_right"}:
            raise DirectorProjectError("Scene camera must be static, push_in, pull_out, pan_left or pan_right.")
        if len(caption) > 60:
            raise DirectorProjectError("Scene caption exceeds the two-line B10 readability limit (60 characters).")
        environment = scene.get("environment") or {"setting": location}
        if not isinstance(environment, dict):
            raise DirectorProjectError("Scene environment must be an object.")
        allowed_environment = {"setting", "time_of_day", "weather", "lighting", "palette", "elements"}
        if set(environment) - allowed_environment:
            raise DirectorProjectError("Environment contains unsupported fields.")
        setting = str(environment.get("setting") or location).strip()
        if not setting or len(setting) > 160:
            raise DirectorProjectError("Environment setting must be a bounded description.")
        normalized_environment = {"setting": setting}
        for key in ("time_of_day", "weather", "lighting", "palette"):
            if environment.get(key) is not None:
                value = str(environment[key]).strip()
                if not value or len(value) > 80:
                    raise DirectorProjectError("Environment " + key + " must be a bounded description.")
                normalized_environment[key] = value
        elements = environment.get("elements", [])
        if not isinstance(elements, list) or len(elements) > 16:
            raise DirectorProjectError("Environment elements must be a list of at most 16 items.")
        normalized_environment["elements"] = []
        for element in elements:
            value = str(element).strip()
            if not value or len(value) > 120:
                raise DirectorProjectError("Environment elements must be bounded descriptions.")
            normalized_environment["elements"].append(value)

        props = scene.get("props", [])
        if not isinstance(props, list) or len(props) > 16:
            raise DirectorProjectError("Scene props must be a list of at most 16 items.")
        normalized_props = []
        prop_ids = set()
        for prop in props:
            if not isinstance(prop, dict) or set(prop) - {"id", "asset", "description", "placement"}:
                raise DirectorProjectError("Each prop must have only id, asset, description and placement fields.")
            prop_id = str(prop.get("id") or "").strip()
            asset = str(prop.get("asset") or "").strip()
            description = str(prop.get("description") or "").strip()
            if not SLUG.fullmatch(prop_id) or prop_id in prop_ids or not SLUG.fullmatch(asset):
                raise DirectorProjectError("Prop IDs and reusable asset IDs must be unique safe slugs.")
            if not description or len(description) > 180:
                raise DirectorProjectError("Every prop needs a bounded visual description.")
            prop_ids.add(prop_id)
            item = {"id": prop_id, "asset": asset, "description": description}
            if prop.get("placement") is not None:
                placement = str(prop["placement"]).strip()
                if not placement or len(placement) > 120:
                    raise DirectorProjectError("Prop placement must be a bounded description.")
                item["placement"] = placement
            normalized_props.append(item)

        prop_ids = {item["id"] for item in normalized_props}
        held_by = {}
        last_contact_end = {}
        last_actor_contact_end = {}
        for action in sorted(normalized_actions, key=lambda item: (item["start_seconds"], item["end_seconds"])):
            kind = action["type"]
            if kind not in {"reach", "pickup", "put_down", "handoff"}:
                continue
            target = action.get("target")
            if target not in prop_ids:
                raise DirectorProjectError(
                    f"{kind} action must target a prop declared in its scene."
                )
            actor = action["character"]
            if action["start_seconds"] < last_contact_end.get(target, -1.0):
                raise DirectorProjectError("Prop contact actions cannot overlap on the same object.")
            last_contact_end[target] = action["end_seconds"]
            participants = [actor]
            if kind == "handoff":
                participants.append(action["partner"])
            for participant in participants:
                if action["start_seconds"] < last_actor_contact_end.get(participant, -1.0):
                    raise DirectorProjectError("A character cannot perform overlapping prop-contact actions.")
                last_actor_contact_end[participant] = action["end_seconds"]
            if kind == "reach":
                continue
            current_holder = held_by.get(target)
            if kind == "pickup":
                if current_holder is not None:
                    raise DirectorProjectError("A prop cannot be picked up while another character holds it.")
                held_by[target] = actor
            elif kind == "put_down":
                if current_holder != actor:
                    raise DirectorProjectError("A character can put down only a prop they already hold.")
                held_by[target] = None
            elif kind == "handoff":
                if current_holder != actor:
                    raise DirectorProjectError("A character can hand off only a prop they already hold.")
                held_by[target] = action["partner"]

        normalized_scenes.append({
            "id": sid, "duration_seconds": round(duration, 3),
            "location": location, "environment": normalized_environment,
            "props": normalized_props, "characters": list(members),
            "actions": normalized_actions, "caption": caption, "camera": camera,
        })
        total += duration
    if total > 180:
        raise DirectorProjectError("Director plan exceeds the 180-second project limit.")
    return {
        "schema_version": 1, "title": title, "premise": premise,
        "language": "en", "cast": normalized_cast,
        "scenes": normalized_scenes, "duration_seconds": round(total, 3),
        "render_status": "authoring_manifest_only",
    }


def retime_director_plan(plan: dict, target_duration: float) -> dict:
    """Scale authored scene/action times to the measured final narration duration."""
    import copy
    normalized = validate_director_plan(plan)
    target = _finite_number(target_duration, "Target narration duration", 0.5)
    if target > 180:
        raise DirectorProjectError("Measured narration exceeds the 180-second Director project limit.")
    original = float(normalized["duration_seconds"])
    if original <= 0:
        raise DirectorProjectError("Cannot retime a zero-duration Director plan.")
    factor = target / original
    result = copy.deepcopy(normalized)
    for scene in result["scenes"]:
        duration = round(float(scene["duration_seconds"]) * factor, 3)
        if duration < 0.5:
            raise DirectorProjectError("Retimed scene would be shorter than 0.5 seconds.")
        scene["duration_seconds"] = duration
        for action in scene["actions"]:
            start = round(float(action["start_seconds"]) * factor, 3)
            end = round(float(action["end_seconds"]) * factor, 3)
            end = min(end, duration)
            if end <= start:
                raise DirectorProjectError("Retimed action interval became too short.")
            action["start_seconds"] = start
            action["end_seconds"] = end
    return validate_director_plan(result)


def build_director_project(plan: dict, output_dir: str | Path, job_id: str) -> Path:
    """Write deterministic authoring files without invoking a renderer."""
    if not JOB_ID.fullmatch(str(job_id)):
        raise DirectorProjectError("Invalid Mythveil job ID.")
    project = validate_director_plan(plan)
    raw_root = Path(output_dir).expanduser()
    if raw_root.is_symlink():
        raise DirectorProjectError("Project output root must not be a symlink.")
    root = raw_root.resolve()
    if root.is_symlink():
        raise DirectorProjectError("Project output root must not be a symlink.")
    destination = root / job_id
    destination.mkdir(parents=True, exist_ok=False)
    (destination / "scenes").mkdir()
    (destination / "project.json").write_text(
        json.dumps(project, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    timeline = {
        "schema_version": 1, "fps": 60, "aspect_ratio": "9:16",
        "duration_seconds": project["duration_seconds"],
        "scenes": [], 
    }
    cursor = 0.0
    for scene in project["scenes"]:
        timeline["scenes"].append({
            "id": scene["id"], "start_seconds": round(cursor, 3),
            "end_seconds": round(cursor + scene["duration_seconds"], 3),
            "camera": scene["camera"],
        })
        scene_payload = {
            "schema_version": 1, "scene": scene,
            "cast": project["cast"],
        }
        (destination / "scenes" / (scene["id"] + ".json")).write_text(
            json.dumps(scene_payload, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        cursor += scene["duration_seconds"]
    (destination / "timeline.json").write_text(
        json.dumps(timeline, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return destination
