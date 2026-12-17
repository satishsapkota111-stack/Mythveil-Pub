"""Creator-independent workflow routing and storage policy.

Standard Creator jobs may use Cf, An or Ag. How, What If and Why are
independently pinned to An/Stickmen and ignore Creator Admin mode.
"""
from __future__ import annotations

import re
from pathlib import Path

from production_modes import CF, AN, AG, normalize_production_mode

CF_RENDERER = "cf_static"
STICKMEN_RENDERER = "stickmen"
AGNES_RENDERER = "agnes"
_CREATOR_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
SPECIAL_WORKFLOWS = {
    "how", "how_documentary", "whatif", "what_if", "whatif_documentary",
    "why", "why_documentary",
}
# Code-owned generator defaults for independent special commands. Change only
# this mapping to move a special workflow to another renderer; Creator Admin
# mode and niche assignments are deliberately not consulted.
SPECIAL_WORKFLOW_GENERATORS = {"how": AN, "whatif": AN, "why": AN}
SPECIAL_WORKFLOW_CONFIG_VERSION = 1
_RENDERERS = {CF: CF_RENDERER, AN: STICKMEN_RENDERER, AG: AGNES_RENDERER}


def special_workflow_generator(workflow: object, configured_mode: object = None) -> str:
    """Resolve a new job's code default or normalize an existing job snapshot."""
    name = str(workflow or "").strip().casefold().replace("-", "_").replace(" ", "_")
    aliases = {"how_documentary": "how", "what_if": "whatif",
               "whatif_documentary": "whatif", "why_documentary": "why"}
    name = aliases.get(name, name)
    if name not in SPECIAL_WORKFLOW_GENERATORS:
        raise ValueError("Unknown special workflow generator.")
    configured = normalize_production_mode(SPECIAL_WORKFLOW_GENERATORS[name])
    # This function is for NEW job creation only. It refuses a caller-supplied
    # mode that differs from the code-owned mapping, preventing accidental
    # leakage of Creator Admin assignments into special workflows.
    if configured_mode is not None and normalize_production_mode(configured_mode) != configured:
        raise ValueError("Special workflow generator must match its code-defined configuration.")
    return configured


def creator_storage_root(creator_id: object, project_root: str | Path | None = None) -> Path:
    """Return an isolated data root for any registered Creator ID.

    The original Creator keeps its historical directory for compatibility;
    every other present or future ID gets its own creators/<id> directory.
    """
    value = str(creator_id or "").strip()
    if not _CREATOR_ID.fullmatch(value):
        raise ValueError("A valid Creator ID is required.")
    root = Path(project_root).expanduser() if project_root is not None else Path.home() / "Mythveil"
    if value == "mythveil_creator":
        return root / "creator"
    return root / "creators" / value


def renderer_for_workflow(workflow: object, production_mode: object = None) -> str:
    """Resolve standard and special workflows through the same Cf/An/Ag registry."""
    name = str(workflow or "creator").strip().casefold().replace("-", "_").replace(" ", "_")
    if name in SPECIAL_WORKFLOWS:
        # New jobs use the code-owned mapping. Existing An snapshots remain
        # valid after a future default switch, but a Creator Admin mode or an
        # unrelated provider must never leak into a special workflow.
        mode = normalize_production_mode(production_mode) if production_mode is not None else special_workflow_generator(name)
        configured = special_workflow_generator(name)
        if mode not in {configured, AN}:
            raise ValueError("Special workflow renderer must be its configured generator or a frozen An snapshot.")
        return _RENDERERS[mode]
    if name not in {"creator", "trends", "script", "ready_script", "creator_script"}:
        raise ValueError("Unknown Mythveil production workflow.")
    if production_mode is None:
        raise PermissionError("Admin-assigned Cf, An or Ag mode is required.")
    return _RENDERERS[normalize_production_mode(production_mode)]


def video_provider_label(workflow: object, production_mode: object = None,
                         video_provider: object = None) -> str:
    """Return the user-facing renderer name from the exact frozen job route."""
    name = str(workflow or "creator").strip().casefold().replace("-", "_").replace(" ", "_")
    special = name in SPECIAL_WORKFLOWS
    if not special and name not in {"creator", "trends", "script", "ready_script", "creator_script"}:
        raise ValueError("Unknown Mythveil production workflow.")
    if production_mode is None and not special:
        raise PermissionError("Admin-assigned Cf, An or Ag mode is required.")
    mode = (
        (normalize_production_mode(production_mode) if production_mode is not None
         else special_workflow_generator(name))
        if special else normalize_production_mode(production_mode or AG)
    )
    if special and mode not in {special_workflow_generator(name), AN}:
        raise ValueError("Special workflow renderer must match its configured generator or a frozen An snapshot.")
    expected_provider = "agnes" if mode == AG else "native"
    provider = str(video_provider or expected_provider).strip().casefold()
    if provider not in {"native", "agnes"}:
        raise ValueError("Job contains an unsupported frozen video provider.")
    if special and provider != expected_provider:
        raise ValueError("Special job provider does not match its special-generator snapshot.")
    # Preserve legacy standard Creator jobs that were explicitly frozen to
    # Agnes even when their Admin mode was Cf/An.
    if mode == AG and provider != "agnes":
        raise ValueError("Ag mode requires the Agnes renderer.")
    if provider == "agnes":
        return "Agnes AI-generated video"
    return {
        CF: "Cf illustrated video",
        AN: "Stickmen-style An animation video",
        AG: "Agnes AI-generated video",
    }[mode]
