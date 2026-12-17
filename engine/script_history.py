"""Creator-isolated context for avoiding repeated visual/story motifs.

Reads only local Mythveil job manifests and already-written script JSON files.
It never changes jobs or shares one Creator's script history with another.
"""
from __future__ import annotations

import json
from pathlib import Path


ENGINE = Path(__file__).resolve().parent
DEFAULT_ROOTS = (
    ENGINE / "jobs",
    ENGINE / "how_jobs",
    ENGINE / "whatif_jobs",
    ENGINE / "why_jobs",
)


def _short(value, limit=150):
    return " ".join(str(value or "").split())[:limit]


def recent_script_context(creator_id, exclude_job_id=None, roots=None, limit=8):
    creator_id = str(creator_id or "").strip()
    if not creator_id:
        return ""
    candidates = []
    for root in roots or DEFAULT_ROOTS:
        root = Path(root)
        if root.is_symlink() or not root.is_dir():
            continue
        try:
            folders = sorted(
                (item for item in root.iterdir() if item.is_dir() and not item.is_symlink()),
                key=lambda item: item.stat().st_mtime,
                reverse=True,
            )[:200]
        except OSError:
            continue
        for folder in folders:
            if folder.name == str(exclude_job_id or ""):
                continue
            manifest_path = folder / "job.json"
            script_path = folder / "script" / "script.json"
            try:
                if manifest_path.is_symlink() or script_path.is_symlink():
                    continue
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                if str(manifest.get("creator_id") or "") != creator_id:
                    continue
                if not script_path.is_file():
                    continue
                script = json.loads(script_path.read_text(encoding="utf-8"))
                if not isinstance(script, dict) or not str(script.get("title") or "").strip():
                    continue
                created = str(manifest.get("created_at") or manifest.get("updated_at") or "")
                candidates.append((created, folder.name, script, manifest))
            except (OSError, ValueError, TypeError):
                continue

    candidates.sort(key=lambda row: row[0], reverse=True)
    lines = [
        "RECENT SCRIPTS FOR THIS CREATOR — VARIETY CONTEXT",
        "Use this only to avoid accidental repetition. It is not a ban on a motif "
        "when the new approved topic genuinely requires it.",
        "Vary away from recent character designs, animal mascots, religious/cultural "
        "imagery, settings, symbols, story mechanisms and visual shorthand.",
    ]
    for _, job_id, script, manifest in candidates[:max(1, int(limit))]:
        scenes = script.get("scenes", [])
        settings, props, characters = [], [], []
        for scene in scenes if isinstance(scenes, list) else []:
            if not isinstance(scene, dict):
                continue
            visual = scene.get("visual", {}) if isinstance(scene.get("visual"), dict) else {}
            setting = _short(visual.get("setting") or scene.get("environment"), 90)
            if setting and setting not in settings:
                settings.append(setting)
            raw_props = visual.get("props", scene.get("background_props", []))
            if isinstance(raw_props, list):
                for item in raw_props:
                    value = _short(item, 50)
                    if value and value not in props:
                        props.append(value)
            raw_chars = visual.get("characters", [])
            if isinstance(raw_chars, list):
                for item in raw_chars:
                    if not isinstance(item, dict):
                        continue
                    value = _short(
                        str(item.get("name") or item.get("character_id") or "character")
                        + ": " + str(item.get("design") or ""),
                        130,
                    )
                    if value and value not in characters:
                        characters.append(value)
        guide = _short(script.get("guide_description"), 180)
        premise = _short(manifest.get("premise") or manifest.get("question"), 160)
        parts = [
            "- " + _short(script.get("title"), 100) + " [job " + job_id + "]",
        ]
        if premise:
            parts.append("topic: " + premise)
        if characters:
            parts.append("characters: " + "; ".join(characters[:3]))
        if guide:
            parts.append("guide: " + guide)
        if settings:
            parts.append("settings: " + "; ".join(settings[:3]))
        if props:
            parts.append("props/motifs: " + "; ".join(props[:5]))
        lines.append(" | ".join(parts))
    if len(lines) == 3:
        return ""
    return "\n".join(lines)[:5000]
