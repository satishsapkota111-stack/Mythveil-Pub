#!/usr/bin/env python3
"""Offline regression tests for Mythveil's story-to-animation script contract."""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from contextlib import nullcontext
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "engine"))

from intelligence import (  # noqa: E402
    _run_cloud_candidates,
    _script_duration_contract,
    _script_visual_contract,
    _validate_illustrated_2d_script,
    _recover_existing_script,
    _atomic_save_script,
    _build_local_script_prompt,
)
from model_queue import model_queue_lock  # noqa: E402
from model_router import expand_candidates  # noqa: E402
from pipeline.niche_config import build_creator_topic_config, resolve_production_mode
from pipeline.orchestrator import _uses_agnes_creator_provider, _render_creator_video
from pipeline.production import _validate_story_word_count, _narrator_segment
from pipeline.subtitle_engine import word_events_from_timeline, write_word_subtitles, write_srt_subtitles, word_subtitle_video_filter
from production_modes import CF, AN, AG, normalize_production_mode, production_mode_label
from pipeline.workflow_routing import AGNES_RENDERER, CF_RENDERER, STICKMEN_RENDERER, renderer_for_workflow, video_provider_label
from agnes_adapter_tests import run_tests as run_agnes_adapter_tests
sys.path.insert(0, str(ROOT / "creator" / "inbox"))
import trends_engine  # noqa: E402
# engine/ is on sys.path for pipeline imports. Force the legacy module name to
# resolve to the Creator compatibility shim, not engine/idea_delivery.py.
import importlib.util  # noqa: E402
_idea_delivery_path = ROOT / "creator" / "inbox" / "idea_delivery.py"
_idea_delivery_spec = importlib.util.spec_from_file_location("idea_delivery", _idea_delivery_path)
if _idea_delivery_spec is None or _idea_delivery_spec.loader is None:
    raise RuntimeError("Creator idea-delivery compatibility module cannot be loaded.")
_idea_delivery_module = importlib.util.module_from_spec(_idea_delivery_spec)
sys.modules["idea_delivery"] = _idea_delivery_module
_idea_delivery_spec.loader.exec_module(_idea_delivery_module)
from idea_delivery_contract_tests import IdeaDeliveryContracts  # noqa: E402


NARRATION = (
    "At dawn, Mira opened the gate. "
    "The bell rang from the empty tower. "
    "\"Wait for me!\" called Mira. "
    "Then Kai pulled the rope. "
    "Together, they closed the gate before the storm."
)

DESIGN = (
    "Original fictional human stickman character with a simple expressive face, "
    "short dark hair, a bright scarf, simple clothing, two arms, "
    "two legs and simple shoes."
)


def make_scene(index: int, mode: str) -> dict:
    scene = {
        "beat": "Story beat " + str(index),
        "narration_segment": "incorrect model-generated segment",
        "dialogue": (
            [{
                "speaker_id": "mira_lead",
                "text": "Wait for me!",
                "expression": "urgent",
                "delivery": "calling",
            }]
            if index == 0 else []
        ),
        "visual": {
            "setting": "Stone courtyard beside an old wooden gate",
            "mood": "tense but hopeful",
            "action": "Mira and Kai work together to close the gate",
            "camera": "medium",
            "characters": [{
                "character_id": "mira_lead",
                "name": "Mira",
                "design": DESIGN,
                "voice_profile": "male",
                "position": "center",
                "expression": "determined",
                "action": "turns and pulls the heavy gate closed",
                "timeline": [
                    {"start": 0.0, "end": 0.5,
                     "action": "speaks while turning the full body toward the gate"},
                    {"start": 0.5, "end": 1.0,
                     "action": "pulls the gate with coordinated arms, torso and legs"},
                ],
            }],
            "props": [],
        },
    }
    if mode == "3d":
        scene["visual"]["motion_timeline"] = {
            "schema_version": 1,
            "environment": [
                {"start": 0.0, "end": 0.5, "action": "mist drifts across the courtyard"},
                {"start": 0.5, "end": 1.0, "action": "wind moves the hanging leaves"},
            ],
            "props": [],
        }
    return scene


def test_mode(mode: str) -> None:
    data = {
        "title": "The Gate Before the Storm",
        "narration": NARRATION,
        "scenes": [make_scene(i, mode) for i in range(5)],
    }
    clean = _validate_illustrated_2d_script(data, {}, mode)
    source_words = re.findall(r"\w+", clean["narration"].casefold())
    scene_words = re.findall(
        r"\w+",
        " ".join(scene["narration_segment"] for scene in clean["scenes"]).casefold(),
    )
    assert source_words == scene_words, mode + ": transcript coverage changed"
    assert len(clean["scenes"]) == 5, mode + ": scene count changed"
    dialogue = [
        line
        for scene in clean["scenes"]
        for line in scene.get("dialogue", [])
    ]
    assert len(dialogue) == 1, mode + ": dialogue metadata was lost"
    assert dialogue[0]["text"] == "Wait for me!", mode
    assert any(
        "Wait for me!" in scene["narration_segment"]
        and scene["dialogue"]
        for scene in clean["scenes"]
    ), mode + ": dialogue was not attached to its transcript segment"
    assert all(
        "motion_timeline" not in scene["visual"]
        for scene in clean["scenes"]
    ), mode + ": renderer-specific motion leaked into the shared script"





def test_malformed_optional_dialogue_metadata_does_not_reject_story() -> None:
    data = {
        "title": "Dialogue Metadata Recovery",
        "narration": NARRATION,
        "scenes": [make_scene(i, "Ag") for i in range(5)],
    }
    data["scenes"][0]["dialogue"] = "Wait for me!"
    data["scenes"][1]["dialogue"] = [None, "not a dialogue object"]
    clean = _validate_illustrated_2d_script(data, {}, "Ag")
    assert len(clean["scenes"]) == 5
    assert clean["narration"] == NARRATION
    assert clean["scenes"][0]["dialogue"] == []
    assert clean["scenes"][1]["dialogue"] == []



def test_recoverable_story_schema_omissions() -> None:
    data = {
        "title": "Recoverable Character Schema",
        "narration": NARRATION,
        "scenes": [make_scene(i, "Ag") for i in range(5)],
    }
    scene = data["scenes"][0]
    scene["beat"] = ""
    character = scene["visual"]["characters"][0]
    character["character_id"] = "driver leo"
    scene["dialogue"] = []
    character["name"] = ""
    character["design"] = ""
    character["description"] = (
        "A fictional middle-aged driver with a weathered face, short dark hair, "
        "a navy work jacket and a reflective safety vest."
    )
    character["action"] = ""
    clean = _validate_illustrated_2d_script(data, {}, "Ag")
    recovered = clean["scenes"][0]["visual"]["characters"][0]
    assert clean["scenes"][0]["beat"] == NARRATION.split(". ")[0] + "."
    assert recovered["character_id"] == "driver_leo"
    assert recovered["name"] == "Driver Leo"
    assert recovered["design"].startswith("Original fictional character:")
    assert recovered["action"] == scene["visual"]["action"]
    assert clean["narration"] == NARRATION
    assert any("Wait for me!" in item["narration_segment"] for item in clean["scenes"])



def test_script_artifact_recovery() -> None:
    import tempfile

    with tempfile.TemporaryDirectory() as temp:
        target = Path(temp) / "script.json"
        validator = lambda value: value if isinstance(value, dict) and value.get("valid") else (_ for _ in ()).throw(ValueError("invalid script"))
        valid = {"valid": True, "title": "Recovered"}
        target.write_text(json.dumps(valid), encoding="utf-8")
        assert _recover_existing_script(target, validator) == valid
        assert target.is_file()

        # An incomplete, unapproved artifact is quarantined so generation can retry.
        target.write_text("{partial", encoding="utf-8")
        assert _recover_existing_script(target, validator) is None
        assert not target.exists()
        assert list(Path(temp).glob("script.json.invalid*"))

        # Review-visible artifacts are never moved or overwritten on validation failure.
        target.write_text("{approved-partial", encoding="utf-8")
        before = target.read_text(encoding="utf-8")
        try:
            _recover_existing_script(target, validator, immutable=True)
            raise AssertionError("Invalid immutable script unexpectedly passed.")
        except ValueError:
            pass
        assert target.read_text(encoding="utf-8") == before

        _atomic_save_script(target, valid)
        assert json.loads(target.read_text(encoding="utf-8")) == valid
        assert not target.with_suffix(".json.tmp").exists()


def test_word_subtitle_engine() -> None:
    timeline = {
        "schema_version": 1,
        "duration_seconds": 2.0,
        "segments": [
            {"text": "A bright idea arrives.", "start_seconds": 0.0, "end_seconds": 1.0},
            {"text": "Then everything changes!", "start_seconds": 1.2, "end_seconds": 2.0},
        ],
    }
    events = word_events_from_timeline(timeline)
    expected = ["A", "bright", "idea", "arrives.", "Then", "everything", "changes!"]
    assert [event[2] for event in events] == expected
    assert all(start < end for start, end, _word in events)
    assert all(events[i][1] <= events[i + 1][0] + 1e-9 for i in range(len(events) - 1))
    import tempfile
    with tempfile.TemporaryDirectory() as temp:
        target = Path(temp) / "captions.ass"
        # Exercise the same public writer used by every video renderer.
        timeline_path = Path(temp) / "timeline.json"
        timeline_path.write_text(json.dumps(timeline), encoding="utf-8")
        write_word_subtitles(timeline_path, target)
        rendered = target.read_text(encoding="utf-8")
        assert rendered.count("Dialogue:") == len(expected)
        assert "PlayResX: 1080" in rendered and "PlayResY: 1920" in rendered
        assert "Alignment, MarginL, MarginR, MarginV" in rendered
        assert "ass=filename=" in word_subtitle_video_filter(target)
        sidecar = Path(temp) / "captions.srt"
        write_srt_subtitles(timeline_path, sidecar, expected_text="A bright idea arrives. Then everything changes!", audio_duration=2.0)
        assert len([line for line in sidecar.read_text(encoding="utf-8").splitlines() if line.isdigit()]) == len(expected)
        for invalid in (
            {"schema_version": 1, "segments": [{"text": "wrong transcript", "start_seconds": 0, "end_seconds": 1}]},
            {"schema_version": 1, "segments": [{"text": "A bright", "start_seconds": 1, "end_seconds": 2}, {"text": "idea", "start_seconds": 0.5, "end_seconds": 1.5}]},
            {"schema_version": 1, "segments": [{"text": "too late", "start_seconds": 0, "end_seconds": 3}]},
        ):
            try:
                word_events_from_timeline(invalid, expected_text="A bright idea arrives. Then everything changes!", audio_duration=2.0)
                raise AssertionError("Invalid subtitle timeline was accepted.")
            except ValueError:
                pass


def test_stickmen_speech_bubble_uses_measured_dialogue_timing() -> None:
    from pipeline.stickmen_renderer import _scene_frame

    scene = {
        "duration_seconds": 2.0,
        "environment": "plain",
        "character_tracks": [{
            "character_id": "mira",
            "expression": "neutral",
            "action": "speaks",
            "keyframes": [{"t": 0.0, "x": 0.5, "y": 0.76, "pose": "talk", "action": "speaks"}],
        }],
        "dialogue_lines": [{
            "speaker_id": "mira",
            "text": "Wait for me!",
            "start": 0.2,
            "end": 0.4,
        }],
    }
    active = _scene_frame(scene, 0.6)
    inactive = _scene_frame(scene, 1.2)
    assert active.size == (720, 1280)
    assert inactive.size == (720, 1280)
    # The timed bubble occupies the upper-middle region above the speaking actor.
    assert active.getpixel((360, 610)) == (255, 255, 255)
    assert active.getpixel((360, 610)) != inactive.getpixel((360, 610))


def test_stickmen_mouth_pose_uses_measured_speaker_intervals() -> None:
    from pipeline.stickmen_renderer import _scene_frame
    from unittest.mock import patch
    from pipeline import stickmen_renderer

    scene = {
        "duration_seconds": 2.0,
        "environment": "plain",
        "character_tracks": [{
            "character_id": "mira",
            "expression": "neutral",
            "action": "stands still",
            "speaking_intervals": [{"start": 0.2, "end": 0.4}],
            "keyframes": [{"t": 0.0, "x": 0.5, "y": 0.76, "pose": "idle", "action": "stands still"}],
        }],
        "dialogue_lines": [],
    }
    captured = []
    original = stickmen_renderer._draw_character
    def capture(*args, **kwargs):
        captured.append(args[4])
        return original(*args, **kwargs)
    with patch.object(stickmen_renderer, "_draw_character", side_effect=capture):
        _scene_frame(scene, 0.6)
        _scene_frame(scene, 1.2)
    assert captured == ["talk", "idle"], captured


def test_cf_an_mode_compatibility() -> None:
    assert normalize_production_mode("Cf") == "2d"
    assert normalize_production_mode("An") == "3d"
    assert normalize_production_mode("2d") == "2d"
    assert normalize_production_mode("3d") == "3d"
    assert production_mode_label("2d") == "Cf"
    assert production_mode_label("3d") == "An"
    assert normalize_production_mode("Ag") == AG == "ag"
    assert normalize_production_mode("agnes") == AG
    assert production_mode_label("ag") == "Ag"
    assert resolve_production_mode({"production_mode_snapshot": "Cf"}) == CF
    assert resolve_production_mode({"production_mode_snapshot": "An"}) == AN
    assert resolve_production_mode({"production_mode_snapshot": "Ag"}) == AG
    shared_visual_rules = build_creator_topic_config("Cf")["script_rules"]["visual_style"]
    assert shared_visual_rules == build_creator_topic_config("An")["script_rules"]["visual_style"]
    assert shared_visual_rules == build_creator_topic_config("Ag")["script_rules"]["visual_style"]
    assert "Cf, An and Ag" in shared_visual_rules
    contracts = [_script_visual_contract(mode) for mode in ("Cf", "An", "Ag")]
    assert contracts[0] == contracts[1] == contracts[2]
    sample_job = {"title": "Shared story", "content_type": "Original Fiction", "niche": "Wildlife"}
    sample_config = build_creator_topic_config("Cf")
    prompts = [_build_local_script_prompt(sample_job, sample_config, mode) for mode in ("Cf", "An", "Ag")]
    assert prompts[0] == prompts[1] == prompts[2]
    assert renderer_for_workflow("creator", "Cf") == CF_RENDERER
    assert renderer_for_workflow("creator", "An") == STICKMEN_RENDERER
    assert renderer_for_workflow("creator", "Ag") == AGNES_RENDERER
    for workflow in ("how", "what_if"):
        assert renderer_for_workflow(workflow, "An") == STICKMEN_RENDERER
        for invalid_mode in ("Cf", "Ag"):
            try:
                renderer_for_workflow(workflow, invalid_mode)
            except ValueError:
                pass
            else:
                raise AssertionError("Special workflow accepted " + invalid_mode + " renderer mode.")
    assert video_provider_label("creator", "Cf", "native") == "Cf illustrated video"
    assert video_provider_label("creator", "An", "native") == "Stickmen-style An animation video"
    assert video_provider_label("creator", "Ag", "agnes") == "Agnes AI-generated video"
    assert video_provider_label("how") == "Stickmen-style An animation video"
    assert video_provider_label("what_if") == "Stickmen-style An animation video"
    from trends_engine import build_idea_prompt, build_local_idea_prompt
    sample_areas = {"Wildlife": {"query": "Wildlife"}}
    sample_signals = [{"area": "Wildlife", "title": "Rare owl", "source": "feed", "url": "https://example.test"}]
    idea_prompts = [build_idea_prompt(sample_areas, sample_signals, mode) for mode in ("Cf", "An", "Ag")]
    local_prompts = [build_local_idea_prompt(sample_areas, sample_signals, mode) for mode in ("Cf", "An", "Ag")]
    assert idea_prompts[0] == idea_prompts[1] == idea_prompts[2]
    assert local_prompts[0] == local_prompts[1] == local_prompts[2]




def test_creator_renderer_dispatch_matches_locked_mode() -> None:
    from unittest.mock import patch
    with patch("pipeline.stickmen_renderer.render_stickmen_video", return_value="stickmen.mp4") as stickmen, \
         patch("pipeline.orchestrator.render_illustrated_2d_video", return_value="cf.mp4") as cf, \
         patch("pipeline.agnes_renderer.render_agnes_video", return_value="agnes.mp4") as agnes:
        assert _render_creator_video("job-an", STICKMEN_RENDERER, False) == "stickmen.mp4"
        stickmen.assert_called_once_with("job-an")
        cf.assert_not_called()
        agnes.assert_not_called()
        stickmen.reset_mock()
        assert _render_creator_video("job-cf", CF_RENDERER, False) == "cf.mp4"
        cf.assert_called_once_with("job-cf")
        stickmen.assert_not_called()
        cf.reset_mock()
        assert _render_creator_video("job-ag", AGNES_RENDERER, True) == "agnes.mp4"
        agnes.assert_called_once_with("job-ag")
        cf.assert_not_called()
        stickmen.assert_not_called()


def test_special_workflows_use_code_defined_generators_and_replaceable_adapters() -> None:
    workflows = ("how", "how_documentary", "whatif", "what_if",
                 "whatif_documentary", "why", "why_documentary")
    for workflow in workflows:
        assert renderer_for_workflow(workflow) == STICKMEN_RENDERER
        # Special jobs are frozen to Stickmen. Stale standard-renderer
        # snapshots must fail closed rather than silently switching providers.
        assert renderer_for_workflow(workflow, "An") == STICKMEN_RENDERER
        for invalid_mode in ("Cf", "Ag"):
            try:
                renderer_for_workflow(workflow, invalid_mode)
            except ValueError:
                pass
            else:
                raise AssertionError("Special workflow accepted " + invalid_mode + " renderer mode.")
    for relative in ("engine/pipeline/how_pipeline.py",
                     "engine/pipeline/whatif_pipeline.py",
                     "engine/pipeline/why_pipeline.py"):
        source = (ROOT / relative).read_text(encoding="utf-8")
        assert "render_special_workflow_clips" in source, relative
        assert "ensure_special_renderer_available" in source, relative
        assert "special_renderer_for" in source, relative
        assert "render_agnes_workflow_clips" not in source, relative
        assert "production_mode_snapshot" in source, relative  # legacy migration only
        assert "pipeline.osatura_renderer" not in source.casefold(), relative


def test_agnes_provider_is_frozen_and_workflow_scoped() -> None:
    assert not _uses_agnes_creator_provider("creator", {"production_mode_snapshot": "Cf"})
    assert _uses_agnes_creator_provider("creator", {"production_mode_snapshot": "Ag"})
    assert _uses_agnes_creator_provider("creator", {"video_provider_snapshot": "agnes", "production_mode_snapshot": "Cf"})
    assert not _uses_agnes_creator_provider("creator", {"production_mode_snapshot": "Cf"})
    assert not _uses_agnes_creator_provider("creator", {"video_provider_snapshot": "native", "production_mode_snapshot": "An"})
    # Special dispatch ignores the Creator's legacy mode and follows its own
    # code default or immutable special_generator_snapshot.
    assert _uses_agnes_creator_provider("how", {"production_mode_snapshot": "Cf"}) is False
    assert _uses_agnes_creator_provider("how", {"special_generator_snapshot": "An"}) is False
    assert _uses_agnes_creator_provider("what_if", {"special_generator_snapshot": "An"}) is False
    for workflow in ("how", "what_if", "why"):
        for invalid_snapshot in ("Cf", "Ag"):
            try:
                _uses_agnes_creator_provider(
                    workflow, {"special_generator_snapshot": invalid_snapshot}
                )
            except ValueError:
                pass
            else:
                raise AssertionError("Special workflow accepted invalid snapshot " + invalid_snapshot)
    try:
        _uses_agnes_creator_provider("creator", {"video_provider_snapshot": "unknown", "production_mode_snapshot": "Cf"})
    except ValueError:
        pass
    else:
        raise AssertionError("Unknown frozen video provider must fail closed.")


def test_live_how_smoke_test_has_no_fixed_scene_count_gate() -> None:
    source = (ROOT / "tools" / "mythveil_agent.py").read_text(encoding="utf-8")
    assert "not 6 <= len(scenes) <= 9" not in source
    assert "not scenes or any(not isinstance(scene, dict) for scene in scenes)" in source
    assert "Cloud How smoke test returned no valid story scenes" in source



def test_cloud_fallback_is_sequential_and_stops_on_success() -> None:
    calls = []
    def primary(prompt):
        calls.append("primary")
        return '{"title":"ok","narration":"spoken words","scenes":[]}'
    def secondary(prompt):
        calls.append("secondary")
        raise AssertionError("secondary must not run after primary succeeds")
    with patch("intelligence._omniroute_is_enabled", return_value=False):
        result, meta = _run_cloud_candidates(
            "contract test", primary, "prompt", lambda value: value,
            "json", secondary_function=secondary
        )
    assert result["title"] == "ok" and calls == ["primary"], calls
    assert meta["fallback_used"] is False


def test_cloud_validation_failure_gets_one_targeted_repair_attempt() -> None:
    calls = []
    def primary(prompt):
        calls.append(prompt)
        return ('{"title":"Repair test","narration":"A complete story is ready.","scenes":[],"ok":false}'
                if len(calls) == 1 else
                '{"title":"Repair test","narration":"A complete story is ready.","scenes":[],"ok":true}')
    def validate(value):
        if not value.get("ok"):
            raise ValueError("missing ok field")
        return value
    with patch("intelligence._omniroute_is_enabled", return_value=False):
        result, meta = _run_cloud_candidates("repair contract", primary, "original prompt", validate, "script")
    assert result["ok"] is True and len(calls) == 2
    assert "REPAIR YOUR PREVIOUS JSON RESPONSE" in calls[1]
    assert meta["fallback_used"] is False


def test_cloud_rate_limit_gets_one_bounded_retry() -> None:
    calls = []
    def primary(prompt):
        calls.append(prompt)
        if len(calls) == 1:
            raise RuntimeError("AI provider HTTP 429: rate limit reached")
        return '{"title":"Rate-limit test","narration":"A complete story is ready.","scenes":[],"ok":true}'
    with patch("intelligence.time.sleep") as sleep:
        with patch("intelligence._omniroute_is_enabled", return_value=False):
            result, meta = _run_cloud_candidates("retry contract", primary, "prompt", lambda value: value, "script")
    assert result["ok"] is True and len(calls) == 2
    sleep.assert_called_once_with(3)
    assert meta["fallback_used"] is False

def test_ideas_stage_preserves_explicit_provider_order() -> None:
    """Trends owns a persisted primary choice; the shared router must not rotate it."""
    def groq(prompt, **kwargs):
        return prompt
    def gemini(prompt, **kwargs):
        return prompt
    groq.__name__ = "_groq"
    gemini.__name__ = "_gemini"

    import model_router
    from unittest.mock import patch
    with patch.object(
        model_router, "_models",
        side_effect=lambda provider, stage: [provider + "-contract-model"]
    ):
        candidates = expand_candidates("Trend idea generation", [groq, gemini])
    assert [candidate._mythveil_provider for candidate in candidates] == [
        "GROQ", "GEMINI"
    ]


def test_custom_writer_order_is_preserved() -> None:
    """Custom callback order is explicit and must not be changed by provider rotation."""
    def primary(prompt):
        return prompt
    def secondary(prompt):
        return prompt + " secondary"

    assert expand_candidates("script contract", [primary, secondary]) == [
        primary, secondary
    ]



def test_cloud_exhaustion_remains_retryable_without_local_runtime() -> None:
    calls = []
    def primary(prompt):
        calls.append("primary")
        raise RuntimeError("primary unavailable")
    def secondary(prompt):
        calls.append("secondary")
        raise RuntimeError("secondary unavailable")
    try:
        with patch("intelligence._omniroute_is_enabled", return_value=False):
            _run_cloud_candidates("contract test", primary, "cloud prompt", lambda value: value,
                                  "script", secondary_function=secondary)
    except RuntimeError as exc:
        message = str(exc)
        assert "No local model fallback is configured" in message
        assert "primary unavailable" in message and "secondary unavailable" in message
        assert "retryable" in message
    else:
        raise AssertionError("Cloud exhaustion must leave the job retryable.")
    assert calls == ["primary", "secondary"], calls


def test_cloud_validation_feedback_reaches_secondary_writer_and_remains_retryable() -> None:
    cloud_prompts = {"primary": [], "secondary": []}
    def primary(prompt):
        cloud_prompts["primary"].append(prompt)
        raise ValueError("narration below minimum")
    def secondary(prompt):
        cloud_prompts["secondary"].append(prompt)
        raise ValueError("character continuity mismatch")
    try:
        with patch("intelligence._omniroute_is_enabled", return_value=False):
            _run_cloud_candidates("feedback test", primary, "original script prompt", lambda value: value,
                                  "script", secondary_function=secondary)
    except RuntimeError as exc:
        assert "narration below minimum" in str(exc)
        assert "character continuity mismatch" in str(exc)
        assert "retryable" in str(exc)
    else:
        raise AssertionError("Cloud validation failure must remain retryable.")
    assert len(cloud_prompts["primary"]) == 1 and len(cloud_prompts["secondary"]) == 1
    assert "narration below minimum" in cloud_prompts["secondary"][0]


def test_cloud_pool_exhausts_all_models_without_local_runtime() -> None:
    import intelligence
    calls = []
    candidates = []
    for model in ("gemini-a", "gemini-b", "groq-a", "groq-b"):
        def invoke(prompt, _model=model, **kwargs):
            calls.append(_model)
            raise RuntimeError(_model + " unavailable")
        invoke.__name__ = "_gemini" if model.startswith("gemini") else "_groq_script"
        invoke._mythveil_model_id = model
        candidates.append(invoke)
    with patch.object(intelligence, "_expand_model_pool", return_value=candidates):
        try:
            _run_cloud_candidates("Script writing", candidates[0], "full prompt", lambda value: value,
                                  "script", secondary_function=candidates[2])
        except RuntimeError as exc:
            message = str(exc)
            assert "No local model fallback is configured" in message
            for model in ("gemini-a", "gemini-b", "groq-a", "groq-b"):
                assert model in message
        else:
            raise AssertionError("Cloud writer exhaustion must remain retryable.")
    assert calls == ["gemini-a", "gemini-b", "groq-a", "groq-b"], calls

def test_script_duration_contract_is_shared_and_dynamic() -> None:
    assert _script_duration_contract({}, {"script_rules": {"target_duration_seconds": 75}}) == (75, 165, 195, "a story-appropriate number of")
    assert _script_duration_contract({}, {"script_rules": {"target_duration_seconds": 90}}) == (90, 198, 234, "a story-appropriate number of")
    assert _script_duration_contract({}, {"script_rules": {"target_duration_seconds": 150}}) == (150, 460, 500, "a story-appropriate number of")
    assert _script_duration_contract({}, {}) == (120, 264, 312, "a story-appropriate number of")
    assert _script_duration_contract({"target_duration_seconds": 180}, {"script_rules": {"target_duration_seconds": 75}}) == (180, 460, 500, "a story-appropriate number of")


def test_story_word_validation_matches_duration() -> None:
    short_script = {"narration": "word " * 180}
    assert _validate_story_word_count(short_script, {"script_rules": {"target_duration_seconds": 75}}) is short_script
    try:
        _validate_story_word_count({"narration": "word " * 180}, {"script_rules": {"target_duration_seconds": 180}}, {"target_duration_seconds": 180})
    except ValueError as exc:
        assert "180-second" in str(exc)
    else:
        raise AssertionError("180-second job incorrectly accepted a 180-word narration")
    long_script = {"narration": "word " * 480}
    assert _validate_story_word_count(long_script, {"script_rules": {"target_duration_seconds": 150}}, {"target_duration_seconds": 180}) is long_script


def test_all_trend_entry_points_share_fallback_wrapper() -> None:
    expected = ([{"title": "idea"}], "GROQ", [])
    with patch.object(trends_engine, "generate_ideas_with_fallback", return_value=expected) as fallback:
        result = trends_engine.generate_ideas(["folklore"], ["signal"], state_dir="/tmp/mythveil-test", production_mode="2d")
    assert result == expected
    fallback.assert_called_once_with(
        ["folklore"], ["signal"], state_dir="/tmp/mythveil-test",
        production_mode="2d", creator_id=None
    )


def test_model_queue_serializes_shared_resource() -> None:
    import threading
    import time
    from tempfile import TemporaryDirectory

    with TemporaryDirectory() as temp:
        first_entered = threading.Event()
        release_first = threading.Event()
        second_entered = threading.Event()
        order = []

        def first():
            with model_queue_lock("test:shared-model", timeout=5, root=temp):
                order.append("first")
                first_entered.set()
                assert release_first.wait(5)

        def second():
            assert first_entered.wait(5)
            with model_queue_lock("test:shared-model", timeout=5, root=temp):
                order.append("second")
                second_entered.set()

        one = threading.Thread(target=first)
        two = threading.Thread(target=second)
        one.start()
        assert first_entered.wait(5)
        two.start()
        time.sleep(0.2)
        assert not second_entered.is_set(), "same model entered concurrently"
        release_first.set()
        assert second_entered.wait(5), "queued model request did not progress"
        one.join(5)
        two.join(5)
        assert order == ["first", "second"], order



def test_script_validator_repairs_identity_and_dialogue_drift() -> None:
    data = {
        "title": "The Gate Before the Storm",
        "narration": NARRATION,
        "scenes": [make_scene(i, "3d") for i in range(5)],
    }
    data["scenes"][0]["dialogue"] = [{
        "speaker_id": "invented_character",
        "text": "A line that was never spoken",
        "expression": "angry",
        "delivery": "shouting",
    }]
    data["scenes"][1]["visual"]["characters"][0].update({
        "name": "Different Kai",
        "design": "A completely different character design.",
        "voice_profile": "female",
    })
    clean = _validate_illustrated_2d_script(data, {}, "3d")
    assert clean["scenes"][0]["dialogue"] == [], "unsupported dialogue metadata survived"
    first = clean["scenes"][0]["visual"]["characters"][0]
    second = clean["scenes"][1]["visual"]["characters"][0]
    assert (first["name"], first["design"], first["voice_profile"]) == (
        second["name"], second["design"], second["voice_profile"]
    ), "character identity drift was not canonicalized"


def test_120_second_story_rejects_145_words_and_accepts_minimum() -> None:
    config = {"script_rules": {"target_duration_seconds": 120}}
    job = {
        "target_duration_seconds": 120,
        "video_profile": "youtube_shorts",
        "duration_policy_version": 2,
        "min_duration_seconds": 90,
        "max_duration_seconds": 180,
    }
    too_short = {"narration": "word " * 145}
    try:
        _validate_story_word_count(too_short, config, job)
    except ValueError as exc:
        assert "225-450" in str(exc), str(exc)
    else:
        raise AssertionError("120-second story incorrectly accepted 145 words")
    valid = {"narration": "word " * 225}
    assert _validate_story_word_count(valid, config, job) is valid



def test_gemini_api_keys_are_header_only() -> None:
    import model_router
    import intelligence
    from contextlib import nullcontext
    from unittest.mock import patch

    generation = {}
    def fake_generation(url, payload, headers, timeout=90):
        generation.update({"url": url, "headers": dict(headers)})
        return {"candidates": [{
            "finishReason": "STOP",
            "content": {"parts": [{"text": "{}"}]},
        }]}

    with patch.dict("os.environ", {"MYTHVEIL_GEMINI_MODEL": "gemini-3.8-flash"}, clear=True), patch.object(
        intelligence, "get_secret", return_value="test-gemini-key"
    ), patch.object(intelligence, "_model_lock", return_value=nullcontext()), patch.object(
        intelligence, "_http_json", side_effect=fake_generation
    ):
        assert intelligence._gemini("{}") == "{}"

    assert generation["url"] == (
        "https://generativelanguage.googleapis.com/v1beta/models/"
        "gemini-3.8-flash:generateContent"
    ), generation
    assert "key=" not in generation["url"], generation
    assert generation["headers"].get("x-goog-api-key") == "test-gemini-key", generation

    discovery = {}
    model_router._discovery_cache.pop("gemini", None)
    def fake_catalogue(url, headers, timeout=8):
        discovery.update({"url": url, "headers": dict(headers)})
        return {"models": [{
            "name": "models/gemini-3.8-flash",
            "supportedGenerationMethods": ["generateContent"],
            "outputTokenLimit": 8192,
        }]}
    try:
        with patch.object(model_router, "_get_secret", return_value="test-gemini-key"), patch.object(
            model_router, "_get_json", side_effect=fake_catalogue
        ):
            models = model_router._discover_models("gemini")
        assert models == ["gemini-3.8-flash"], models
        assert discovery["url"] == "https://generativelanguage.googleapis.com/v1beta/models", discovery
        assert "key=" not in discovery["url"], discovery
        assert discovery["headers"].get("x-goog-api-key") == "test-gemini-key", discovery
    finally:
        model_router._discovery_cache.pop("gemini", None)


def test_script_model_router_discovers_provider_models() -> None:
    import model_router
    from unittest.mock import patch
    with patch.dict("os.environ", {
        "MYTHVEIL_SCRIPT_DISCOVER_MODELS": "1",
        "MYTHVEIL_SCRIPT_MODELS_PER_PROVIDER": "4",
        "MYTHVEIL_GROQ_MODEL": "groq-primary",
        "MYTHVEIL_GEMINI_MODEL": "gemini-primary",
    }, clear=True), patch.object(
        model_router, "_discover_models",
        side_effect=lambda provider: (
            ["groq-secondary", "groq-tertiary", "groq-fourth"]
            if provider == "groq" else
            ["gemini-secondary", "gemini-tertiary", "gemini-fourth"]
        )
    ):
        from intelligence import _groq_script, _gemini
        candidates = model_router.expand_candidates(
            "Script writing", [_gemini, _groq_script]
        )
    ids = [getattr(item, "_mythveil_model_id", None) for item in candidates]
    assert len(ids) == 8, ids
    assert set(ids) == {
        "gemini-primary", "gemini-secondary", "gemini-tertiary", "gemini-fourth",
        "groq-primary", "groq-secondary", "groq-tertiary", "groq-fourth",
    }, ids
    assert all(getattr(item, "_mythveil_provider", None) in {"GROQ", "GEMINI"}
               for item in candidates)



def test_model_candidate_wrapper_passes_model_id_once() -> None:
    import model_router
    from unittest.mock import patch
    def provider(prompt, model_id=None, **kwargs):
        return model_id, kwargs
    provider.__name__ = "_groq_script"
    with patch.dict("os.environ", {
        "MYTHVEIL_SCRIPT_DISCOVER_MODELS": "0",
        "MYTHVEIL_SCRIPT_MODELS_PER_PROVIDER": "4",
        "MYTHVEIL_GROQ_MODEL": "router-selected-model",
    }, clear=True):
        candidate = model_router.expand_candidates(
            "Script writing", [provider]
        )[0]
    model_id, kwargs = candidate(
        "prompt", model_id="stale-shared-runner-model", timeout=17
    )
    assert model_id == "router-selected-model", model_id
    assert kwargs == {"timeout": 17}, kwargs


def test_runner_leaves_model_id_injection_to_router_candidate() -> None:
    import model_router
    calls = []
    def provider(prompt, model_id=None, **kwargs):
        calls.append((model_id, kwargs))
        return '{"title":"Router candidate test","narration":"The story begins and ends safely.","scenes":[],"ok":true}'
    provider.__name__ = "_gemini"
    with patch.dict("os.environ", {
        "MYTHVEIL_SCRIPT_DISCOVER_MODELS": "0",
        "MYTHVEIL_SCRIPT_MODELS_PER_PROVIDER": "2",
        "MYTHVEIL_GEMINI_MODEL": "selected-gemini",
    }, clear=True), patch.object(
        model_router, "_discover_models", return_value=[]
    ), patch(
        "intelligence._omniroute_is_enabled", return_value=False
    ), patch(
        "intelligence._expand_model_pool",
        side_effect=lambda task, functions: model_router.expand_candidates(task, functions)
    ):
        result, meta = _run_cloud_candidates(
            "Script writing", provider, "prompt", lambda value: value, "script"
        )
    assert result == {
        "title": "Router candidate test",
        "narration": "The story begins and ends safely.",
        "scenes": [], "ok": True,
    }
    assert calls == [("selected-gemini", {"timeout": None, "queue_timeout": None})] or (
        len(calls) == 1 and calls[0][0] == "selected-gemini"
    ), calls
    assert meta["model"] == "selected-gemini"




def test_model_catalog_filters_non_text_models() -> None:
    import model_router
    groq_data = {"data": [
        {"id": "allam-2-7b", "active": True, "max_completion_tokens": 8192},
        {"id": "openai/gpt-oss-20b", "active": True, "max_completion_tokens": 8192},
        {"id": "canopylabs/orpheus-v1-english", "active": True, "max_completion_tokens": 8192},
        {"id": "whisper-large-v3", "active": True, "max_completion_tokens": 8192},
    ]}
    gemini_data = {"models": [
        {"name": "models/gemini-3.1-flash-lite-preview", "supportedGenerationMethods": ["generateContent"], "outputTokenLimit": 8192},
        {"name": "models/gemini-2.5-pro", "supportedGenerationMethods": ["generateContent"], "outputTokenLimit": 8192},
        {"name": "models/gemini-3.1-pro-preview-customtools", "supportedGenerationMethods": ["generateContent"], "outputTokenLimit": 8192},
        {"name": "models/text-embedding-004", "supportedGenerationMethods": ["generateContent"], "outputTokenLimit": 8192},
    ]}
    old_cache = dict(model_router._discovery_cache)
    def fake_json(url, headers, timeout=8):
        return groq_data if "api.groq.com" in url else gemini_data
    try:
        model_router._discovery_cache.clear()
        with patch.object(model_router, "_get_secret", return_value="test-key"), patch.object(
            model_router, "_get_json", side_effect=fake_json
        ):
            groq_models = model_router._discover_models("groq")
            gemini_models = model_router._discover_models("gemini")
        assert groq_models == ["allam-2-7b", "openai/gpt-oss-20b"], groq_models
        assert gemini_models == ["gemini-3.1-flash-lite-preview"], gemini_models
    finally:
        model_router._discovery_cache.clear()
        model_router._discovery_cache.update(old_cache)

def test_completed_audio_stage_requires_measured_timeline() -> None:
    orchestrator_source = (ROOT / "engine" / "pipeline" / "orchestrator.py").read_text(encoding="utf-8")
    production_source = (ROOT / "engine" / "pipeline" / "production.py").read_text(encoding="utf-8")
    assert 'timeline_file = audio_dir / "audio_timeline.json"' in orchestrator_source
    assert 'if _stage_status(job_id, "audio_captions") != "complete" or not timeline_ready:' in orchestrator_source
    assert "expected_scenes <= measured_scenes" in orchestrator_source
    assert 'and {int(item["scene_index"]) for item in timeline_data["segments"]}' in production_source
    assert "AUDIO_TIMELINE_SCHEMA_VERSION" in production_source


def test_character_voice_effects_are_stable_and_distinct() -> None:
    from pipeline.production import _character_voice_effects, _speech_filter_chain

    first = _character_voice_effects("mira")
    assert first == _character_voice_effects("mira")
    assert first != _character_voice_effects("kai")
    assert 0.94 <= first["pitch_ratio"] <= 1.08
    assert 0.96 <= first["speed_factor"] <= 1.08
    filter_chain, recorded = _speech_filter_chain("mira")
    assert recorded == first
    assert "asetrate=22050*" in filter_chain
    assert "aresample=22050" in filter_chain
    assert "atempo=" in filter_chain


def test_narrator_segment_uses_phonon_default_model() -> None:
    narrator = {"id": "phonon-31m-en", "role": "narrator", "model": None}
    assert _narrator_segment("  trailing narration.  ", narrator, 2) == (
        "trailing narration.", narrator, None, None, 2
    )


def test_script_model_pool_has_safe_three_per_provider_cap() -> None:
    import model_router
    with patch.dict("os.environ", {
        "MYTHVEIL_SCRIPT_DISCOVER_MODELS": "0",
        "MYTHVEIL_SCRIPT_MODELS_PER_PROVIDER": "0",
        "MYTHVEIL_SCRIPT_GROQ_MODELS": "groq-a,groq-b,groq-c,groq-d,groq-e",
        "MYTHVEIL_SCRIPT_GEMINI_MODELS": "gemini-a,gemini-b,gemini-c,gemini-d,gemini-e",
    }, clear=True):
        assert model_router._models("groq", "SCRIPT") == ["groq-a", "groq-b", "groq-c"]
        assert model_router._models("gemini", "SCRIPT") == ["gemini-a", "gemini-b", "gemini-c"]


def test_omniroute_optional_fallback_contract() -> None:
    import intelligence
    captured = []
    def fake_http(url, payload, headers, timeout=180):
        captured.append((url, dict(payload), dict(headers), timeout))
        return {"choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}]}
    with patch.object(intelligence.Path, "home", return_value=Path("/nonexistent/mythveil-test-home")), patch.dict("os.environ", {
        "MYTHVEIL_OMNIROUTE_ENABLED": "1",
        "MYTHVEIL_OMNIROUTE_BASE_URL": "http://127.0.0.1:20128/v1",
        "MYTHVEIL_OMNIROUTE_MODEL": "auto",
    }, clear=True), patch.object(intelligence, "get_secret", return_value="sk-local-test-key-123456789"), patch.object(
        intelligence, "_model_lock", return_value=nullcontext()
    ), patch.object(intelligence, "_http_json", side_effect=fake_http):
        result = intelligence._omniroute("return JSON", max_completion_tokens=1234)
    assert result == '{"ok":true}'
    url, payload, headers, timeout = captured[0]
    assert url == "http://127.0.0.1:20128/v1/chat/completions"
    assert payload["model"] == "auto" and payload["max_tokens"] == 1234
    assert payload["response_format"] == {"type": "json_object"}
    assert headers["Authorization"] == "Bearer sk-local-test-key-123456789"
    assert timeout == 180

    calls = []
    def gemini(prompt, **kwargs):
        calls.append("gemini")
        raise RuntimeError("Gemini unavailable")
    gemini.__name__ = "_gemini"
    def groq(prompt, **kwargs):
        calls.append("groq")
        raise RuntimeError("Groq unavailable")
    groq.__name__ = "_groq_script"
    def omni(prompt, **kwargs):
        calls.append("omniroute")
        return '{"ok":true}'
    omni.__name__ = "_omniroute"
    with patch.dict("os.environ", {"MYTHVEIL_OMNIROUTE_ENABLED": "1"}, clear=True), patch.object(
        intelligence, "_omniroute", omni
    ), patch.object(intelligence, "_expand_model_pool", side_effect=lambda task, functions: functions):
        result, meta = _run_cloud_candidates(
            "Script writing", gemini, "prompt", lambda value: value, "json",
            secondary_function=groq, max_completion_tokens=1024,
        )
    assert result == {"ok": True}
    assert calls == ["omniroute"], calls
    assert meta["provider"] == "OMNIROUTE" and meta["fallback_used"] is False

    calls.clear()
    with patch.dict("os.environ", {}, clear=True), patch.object(
        intelligence, "_omniroute", side_effect=AssertionError("disabled route was called")
    ), patch.object(intelligence, "_expand_model_pool", side_effect=lambda task, functions: functions):
        try:
            _run_cloud_candidates(
                "Script writing", gemini, "prompt", lambda value: value, "json",
                secondary_function=groq,
            )
        except RuntimeError:
            pass
        else:
            raise AssertionError("Cloud exhaustion without OmniRoute unexpectedly passed.")
    assert calls == ["gemini", "groq"], calls


def test_groq_reasoning_options_are_model_specific() -> None:
    import intelligence
    captured = []
    def fake_http_json(url, payload, headers, timeout=180):
        captured.append(dict(payload))
        return {"choices": [{"finish_reason": "stop", "message": {"content": "{}"}}]}

    with patch.object(intelligence, "get_secret", return_value="test-key"), patch.object(
        intelligence, "_model_lock", return_value=nullcontext()
    ), patch.object(intelligence, "_http_json", side_effect=fake_http_json):
        intelligence._groq("{}", model_id="allam-2-7b")
        intelligence._groq("{}", model_id="openai/gpt-oss-20b", max_completion_tokens=8192)

    assert captured[0]["max_completion_tokens"] == 4096
    assert captured[1]["max_completion_tokens"] == 4096
    assert "reasoning_effort" not in captured[0]
    assert "reasoning_format" not in captured[0]
    assert captured[1]["reasoning_effort"] == "low"
    assert captured[1]["reasoning_format"] == "hidden"



def test_creator_script_recovery_requires_explicit_idea_approval() -> None:
    """Background retries must not turn an unchosen idea into a generated script."""
    source = (ROOT / "creator" / "bot.py").read_text(encoding="utf-8")
    gate = (
        'if pipeline_name == "standard":\n'
        '                                # Fail closed: background recovery must never invent\n'
        '                                # an idea approval or generate a script for an unchosen idea.\n'
        '                                idea_approval = (job.get("approvals") or {}).get("idea")\n'
        '                                idea_is_approved = (\n'
        '                                    idea_approval is True\n'
        '                                    or (isinstance(idea_approval, dict)\n'
        '                                        and idea_approval.get("approved") is True)\n'
        '                                )\n'
        '                                if not idea_is_approved:\n'
        '                                    continue\n'
    )
    assert gate in source, "Standard script recovery is missing its explicit idea-approval gate."
    assert 'approve(job_id, "idea", approved_by="creator")' in source, (
        "Explicit creator topic/idea submission must persist approval before generation."
    )



def main() -> int:
    from headroom_adapter_tests import main as headroom_adapter_main
    headroom_adapter_main()
    test_recoverable_story_schema_omissions()
    test_creator_script_recovery_requires_explicit_idea_approval()
    test_script_artifact_recovery()
    agnes_source = (ROOT / "engine" / "pipeline" / "agnes_renderer.py").read_text(encoding="utf-8")
    assert "abs(cached_duration - target_duration) <= 0.75" in agnes_source
    test_script_model_router_discovers_provider_models()
    test_model_catalog_filters_non_text_models()
    test_script_model_pool_has_safe_three_per_provider_cap()
    test_narrator_segment_uses_phonon_default_model()
    test_stickmen_speech_bubble_uses_measured_dialogue_timing()
    test_stickmen_mouth_pose_uses_measured_speaker_intervals()
    test_character_voice_effects_are_stable_and_distinct()
    test_completed_audio_stage_requires_measured_timeline()
    test_groq_reasoning_options_are_model_specific()
    test_omniroute_optional_fallback_contract()
    test_model_candidate_wrapper_passes_model_id_once()
    test_runner_leaves_model_id_injection_to_router_candidate()
    test_cloud_pool_exhausts_all_models_without_local_runtime()
    test_mode("2d")
    test_mode("3d")
    test_mode("ag")
    test_mode("ag")
    test_cf_an_mode_compatibility()
    test_creator_renderer_dispatch_matches_locked_mode()
    test_special_workflows_use_code_defined_generators_and_replaceable_adapters()
    test_agnes_provider_is_frozen_and_workflow_scoped()
    test_live_how_smoke_test_has_no_fixed_scene_count_gate()
    test_cloud_fallback_is_sequential_and_stops_on_success()
    test_custom_writer_order_is_preserved()
    test_ideas_stage_preserves_explicit_provider_order()
    test_cloud_exhaustion_remains_retryable_without_local_runtime()
    test_cloud_validation_feedback_reaches_secondary_writer_and_remains_retryable()
    test_script_duration_contract_is_shared_and_dynamic()
    test_story_word_validation_matches_duration()
    test_all_trend_entry_points_share_fallback_wrapper()
    import unittest
    result = unittest.TextTestRunner(verbosity=2).run(
        unittest.defaultTestLoader.loadTestsFromTestCase(IdeaDeliveryContracts)
    )
    assert result.wasSuccessful(), "Idea delivery contracts failed"
    test_model_queue_serializes_shared_resource()
    test_script_validator_repairs_identity_and_dialogue_drift()
    test_120_second_story_rejects_145_words_and_accepts_minimum()
    test_cloud_validation_feedback_reaches_secondary_writer_and_remains_retryable()
    test_cloud_pool_exhausts_all_models_without_local_runtime()
    run_agnes_adapter_tests()
    print("PASS: narration and scene handoffs; Cf/An compatibility; frozen Agnes provider routing; rotating Gemini/Groq multi-model cloud fallback; cloud-only provider isolation; FIFO model lock serialization.")
    return 0


if __name__ == "__main__":
    test_word_subtitle_engine()
    from workflow_routing_contract_tests import main as routing_contract_main
    routing_contract_main()
    raise SystemExit(main())
