"""Mode-specific routing and content workflow policy for Mythveil."""
from __future__ import annotations

import re
from pathlib import Path

from production_modes import CF, AN, ST, normalize_production_mode

CF_RENDERER = "cf_static"
DIRECTOR_RENDERER = "director"
STICKSTAGE_RENDERER = "stickstage"
# Legacy renderer IDs remain readable only for already-created job manifests.
STICKMEN_RENDERER = "stickmen_legacy"
_CREATOR_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
SPECIAL_WORKFLOWS = {
    "how", "how_documentary", "whatif", "what_if", "whatif_documentary",
    "why", "why_documentary",
}
SPECIAL_WORKFLOW_GENERATORS = {"how": AN, "whatif": AN, "why": AN}
SPECIAL_WORKFLOW_CONFIG_VERSION = 2
_RENDERERS = {CF: CF_RENDERER, AN: DIRECTOR_RENDERER, ST: STICKSTAGE_RENDERER}
CONTENT_PROFILES = {
    CF: "illustrated_visual_story",
    AN: "cinematic_directed_stickman_story",
    ST: "dialogue_led_stickman_short",
}


def content_profile_for_mode(mode: object) -> str:
    return CONTENT_PROFILES[normalize_production_mode(mode)]


def special_workflow_generator(workflow: object, configured_mode: object = None) -> str:
    name = str(workflow or "").strip().casefold().replace("-", "_").replace(" ", "_")
    aliases = {"how_documentary": "how", "what_if": "whatif",
               "whatif_documentary": "whatif", "why_documentary": "why"}
    name = aliases.get(name, name)
    if name not in SPECIAL_WORKFLOW_GENERATORS:
        raise ValueError("Unknown special workflow generator.")
    configured = SPECIAL_WORKFLOW_GENERATORS[name]
    if configured_mode is not None and normalize_production_mode(configured_mode) != configured:
        raise ValueError("Special workflows are pinned to An (Director).")
    return configured


def creator_storage_root(creator_id: object, project_root: str | Path | None = None) -> Path:
    value = str(creator_id or "").strip()
    if not _CREATOR_ID.fullmatch(value):
        raise ValueError("A valid Creator ID is required.")
    root = Path(project_root).expanduser() if project_root is not None else Path.home() / "Mythveil"
    return root / "creator" if value == "mythveil_creator" else root / "creators" / value


def renderer_for_workflow(workflow: object, production_mode: object = None) -> str:
    name = str(workflow or "creator").strip().casefold().replace("-", "_").replace(" ", "_")
    if name in SPECIAL_WORKFLOWS:
        mode = normalize_production_mode(production_mode) if production_mode is not None else special_workflow_generator(name)
        if mode != AN:
            raise ValueError("How, What If and Why must use An (Director).")
        return DIRECTOR_RENDERER
    if name not in {"creator", "trends", "script", "ready_script", "creator_script"}:
        raise ValueError("Unknown Mythveil production workflow.")
    if production_mode is None:
        raise PermissionError("Admin-assigned Cf, An or St mode is required.")
    return _RENDERERS[normalize_production_mode(production_mode)]


def video_provider_label(workflow: object, production_mode: object = None,
                         video_provider: object = None) -> str:
    name = str(workflow or "creator").strip().casefold().replace("-", "_").replace(" ", "_")
    special = name in SPECIAL_WORKFLOWS
    if not special and name not in {"creator", "trends", "script", "ready_script", "creator_script"}:
        raise ValueError("Unknown Mythveil production workflow.")
    mode = special_workflow_generator(name) if special and production_mode is None else normalize_production_mode(production_mode or AN)
    if special and mode != AN:
        raise ValueError("Special workflows are pinned to An (Director).")
    expected = "director" if mode == AN else "stickstage" if mode == ST else "cf_static"
    if video_provider and str(video_provider).strip().casefold() not in {expected, "native"}:
        raise ValueError("Job renderer snapshot does not match its production mode.")
    return {CF: "Cf illustrated video", AN: "An — Stickman Video Director", ST: "St — StickStage"}[mode]
