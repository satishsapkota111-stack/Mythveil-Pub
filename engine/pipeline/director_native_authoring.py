"""Creator-side packaging for story-authored native B10 scene modules."""
from __future__ import annotations

import ast
import json
import re
import shutil
import subprocess
import wave
from pathlib import Path

from b10.native_project.build import (
    SCHEMA, PINNED_COMMIT, EXPECTED_WIDTH, EXPECTED_HEIGHT, EXPECTED_FPS, load_manifest,
)
from pipeline.director_project import validate_director_plan

PROJECT_ID = re.compile(r"^[a-z0-9][a-z0-9_-]{1,47}$")
MAX_SCENE_SOURCE = 1_000_000
ALLOWED_IMPORTS = {
    "__future__", "json", "math", "random", "pathlib", "PIL", "numpy",
    "drawing", "actor", "poses", "finish", "performance", "backgrounds",
}


class NativeAuthoringError(ValueError):
    """Raised when Creator did not produce a complete native B10 project."""


def build_native_manifest(plan: object, job_id: str) -> dict:
    """Compile a validated Director plan into the deterministic B10 manifest."""
    if not re.fullmatch(r"^[A-Za-z0-9_-]{3,64}$", str(job_id or "")):
        raise NativeAuthoringError("Native project job_id is invalid.")
    try:
        normalized = validate_director_plan(plan)
    except Exception as exc:
        raise NativeAuthoringError("Director plan is invalid: " + str(exc)[:300]) from exc
    project_id = ("mv-" + str(job_id).lower())[:48]
    if not PROJECT_ID.fullmatch(project_id):
        raise NativeAuthoringError("Native project ID cannot be derived safely from job_id.")
    semantic_beats = []
    captions = []
    camera_plan = []
    contact_plan = []
    cursor = 0.0
    for scene in normalized["scenes"]:
        duration = float(scene["duration_seconds"])
        start = round(cursor, 3)
        end = round(cursor + duration, 3)
        caption_text = str(scene.get("caption") or "").strip()
        if not caption_text:
            raise NativeAuthoringError(
                "Director scene " + str(scene["id"]) + " needs an explicit English caption."
            )
        action_text = "; ".join(
            " ".join(
                part for part in (
                    str(action.get("character") or ""),
                    str(action.get("type") or ""),
                    str(action.get("target") or ""),
                    str(action.get("detail") or ""),
                ) if part
            )
            for action in scene["actions"]
        )
        semantic_beats.append({
            "id": "beat-" + scene["id"],
            "start": start,
            "end": end,
            "trigger": str(scene["environment"].get("setting") or scene["location"]),
            "action": action_text,
            "consequence": caption_text,
        })
        captions.append({
            "id": "caption-" + scene["id"],
            "start": start,
            "end": end,
            "text": caption_text,
        })
        camera_plan.append({
            "id": "camera-" + scene["id"],
            "start": start,
            "end": end,
            "camera": scene["camera"],
        })
        for action_index, action in enumerate(scene["actions"], 1):
            if action["type"] not in {"reach", "pickup", "put_down", "handoff"}:
                continue
            contact = {
                "id": f"contact-{scene['id']}-{action_index}",
                "start": round(start + float(action["start_seconds"]), 3),
                "end": round(start + float(action["end_seconds"]), 3),
                "character": action["character"],
                "type": action["type"],
                "target": action.get("target"),
            }
            if action.get("partner"):
                contact["partner"] = action["partner"]
            contact_plan.append(contact)
        cursor += duration
    manifest = {
        "schema": SCHEMA,
        "source_runtime": {"commit": PINNED_COMMIT},
        "project_id": project_id,
        "job_id": str(job_id),
        "title": normalized["title"],
        "language": "en",
        "width": EXPECTED_WIDTH,
        "height": EXPECTED_HEIGHT,
        "fps": EXPECTED_FPS,
        "duration_seconds": round(cursor, 3),
        "semantic_beats": semantic_beats,
        "captions": captions,
        "camera_plan": camera_plan,
        "contact_plan": contact_plan,
        "director_plan": normalized,
        "audio": {"stems": []},
    }
    return manifest


def validate_scene_source(source: object, required_modules=()) -> str:
    if not isinstance(source, str) or not source.strip() or len(source.encode("utf-8")) > MAX_SCENE_SOURCE:
        raise NativeAuthoringError("Native scene_source must be non-empty UTF-8 Python under 1 MB.")
    try:
        tree = ast.parse(source)
    except SyntaxError as exc:
        raise NativeAuthoringError(f"Native scene_source has invalid Python syntax: {exc.msg}.") from exc

    has_factory = False
    imported_modules = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            names = ([item.name.split(".")[0] for item in node.names]
                     if isinstance(node, ast.Import) else
                     [(node.module or "").split(".")[0]])
            if any(name not in ALLOWED_IMPORTS for name in names):
                raise NativeAuthoringError("Native scene_source imports outside the pinned B10 scene API allowlist.")
            imported_modules.update(names)
            if isinstance(node, ast.ImportFrom) and node.level:
                raise NativeAuthoringError("Relative imports are not allowed in native scene_source.")
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id in {
                "eval", "exec", "compile", "__import__", "open", "input", "breakpoint",
                "globals", "locals", "vars", "getattr", "setattr", "delattr",
            }:
                raise NativeAuthoringError("Native scene_source contains a prohibited dynamic or filesystem call.")
        if isinstance(node, ast.Name) and node.id == "__builtins__":
            raise NativeAuthoringError("Native scene_source cannot access Python builtins directly.")
        if isinstance(node, ast.Attribute) and node.attr in {
            "__globals__", "__subclasses__", "__mro__", "__bases__",
        }:
            raise NativeAuthoringError("Native scene_source contains a prohibited introspection attribute.")
        if isinstance(node, (ast.Global, ast.Nonlocal)):
            raise NativeAuthoringError("Native scene_source cannot mutate global or nonlocal state.")
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "build_scene":
            has_factory = True
    if not has_factory:
        raise NativeAuthoringError("Native scene_source must define build_scene(project_root, runtime_source).")
    required = {"backgrounds", "performance", "finish", "drawing", "actor", "poses"} | set(required_modules)
    missing = sorted(required - imported_modules)
    if missing:
        raise NativeAuthoringError(
            "Native scene_source must use the pinned B10 scene modules: " + ", ".join(missing) + "."
        )
    return source.rstrip() + "\n"


def normalize_native_payload(payload: object, plan: object, job_id: str) -> dict:
    """Accept Creator's compact scene_source response and build its deterministic manifest.

    Older saved jobs that already contain manifest + scene_source remain byte-for-byte
    compatible; new prompts need only return story-specific Python source.
    """
    if not isinstance(payload, dict):
        raise NativeAuthoringError(
            "An script must include director_native_project or a top-level scene_source."
        )
    if isinstance(payload.get("manifest"), dict):
        return payload
    source = payload.get("scene_source")
    if not isinstance(source, str) or not source.strip():
        raise NativeAuthoringError(
            "Director native authoring must return non-empty scene_source Python."
        )
    try:
        manifest = build_native_manifest(plan, job_id)
    except Exception as exc:
        raise NativeAuthoringError(
            "Could not compile the deterministic B10 manifest from director_plan: " + str(exc)[:300]
        ) from exc
    return {"manifest": manifest, "scene_source": source}


def validate_native_payload(payload: object, job_id: str, required_modules=()) -> dict:
    if not isinstance(payload, dict):
        raise NativeAuthoringError("An script must include director_native_project with manifest and scene_source.")
    manifest = payload.get("manifest")
    if not isinstance(manifest, dict):
        raise NativeAuthoringError("director_native_project.manifest must be an object.")
    runtime = manifest.get("source_runtime")
    if (manifest.get("schema") != SCHEMA or not isinstance(runtime, dict)
            or runtime.get("commit") != PINNED_COMMIT):
        raise NativeAuthoringError("Native project must pin the approved B10 runtime and schema.")
    if manifest.get("job_id") != job_id:
        raise NativeAuthoringError("Native project job_id must match the Creator job.")
    if not PROJECT_ID.fullmatch(str(manifest.get("project_id") or "")):
        raise NativeAuthoringError("Native project needs a safe project_id.")
    source = validate_scene_source(payload.get("scene_source"), required_modules=required_modules)
    import tempfile
    with tempfile.TemporaryDirectory(prefix="mythveil-native-manifest-") as temp:
        root = Path(temp)
        (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        try:
            checked = load_manifest(root)
        except SystemExit as exc:
            raise NativeAuthoringError(str(exc)) from exc
    return {"manifest": checked, "scene_source": source}


def materialize_native_project(payload: object, job_id: str,
                               narration_audio: str | Path,
                               destination: str | Path,
                               required_modules=()) -> Path:
    checked = validate_native_payload(payload, job_id, required_modules=required_modules)
    source_audio = Path(narration_audio)
    if source_audio.is_symlink() or not source_audio.is_file():
        raise NativeAuthoringError("Approved narration WAV is required for the native B10 mix.")
    root = Path(destination)
    if root.exists():
        if root.is_symlink() or not root.is_dir():
            raise NativeAuthoringError("Native project destination is unsafe.")
        shutil.rmtree(root)
    root.mkdir(parents=True)
    (root / "audio").mkdir()
    (root / "scene.py").write_text(checked["scene_source"], encoding="utf-8")
    mix = root / "audio" / "mix.wav"
    subprocess.run([
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-i", str(source_audio), "-ar", "48000", "-ac", "2",
        "-c:a", "pcm_s16le", str(mix)
    ], check=True, timeout=180)
    if not mix.is_file() or mix.stat().st_size < 1000:
        raise NativeAuthoringError("Creator could not prepare the native project's aligned PCM audio mix.")
    with wave.open(str(mix), "rb") as audio:
        measured = audio.getnframes() / float(audio.getframerate())
    manifest = checked["manifest"]
    original = float(manifest["duration_seconds"])
    factor = measured / original
    manifest["duration_seconds"] = round(measured, 3)
    for key in ("semantic_beats", "captions", "camera_plan", "contact_plan"):
        for item in manifest[key]:
            item["start"] = round(float(item["start"]) * factor, 3)
            item["end"] = round(float(item["end"]) * factor, 3)
    if manifest["semantic_beats"]:
        manifest["semantic_beats"][0]["start"] = 0.0
        for previous, current in zip(manifest["semantic_beats"], manifest["semantic_beats"][1:]):
            current["start"] = previous["end"]
        manifest["semantic_beats"][-1]["end"] = manifest["duration_seconds"]
    (root / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    load_manifest(root)
    return root
