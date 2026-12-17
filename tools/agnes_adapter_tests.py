"""Offline tests for Mythveil's optional Agnes renderer adapter."""
from __future__ import annotations
import json
import sys
import tempfile
import io
import urllib.error
from email.message import Message
from pathlib import Path
from unittest.mock import patch
ROOT = Path(__file__).resolve().parents[1]
ENGINE = ROOT / "engine"
if str(ENGINE) not in sys.path:
    sys.path.insert(0, str(ENGINE))
from pipeline import agnes_renderer, agnes_queue_monitor, how_pipeline, whatif_pipeline, why_pipeline, osatura_renderer
from pipeline.workflow_routing import AGNES_RENDERER, OSATURA_RENDERER, renderer_for_workflow
from pipeline.agnes_renderer import AgnesAPIError, _result_url, _scene_prompt, _settings_from_mapping, _split_scene_duration, _video_id


def run_tests() -> None:
    assert _settings_from_mapping({"provider": "agnes", "api_key": "hidden"}) == {"provider": "agnes", "api_key": "hidden"}
    assert _settings_from_mapping({"provider": "native", "api_key": ""}) == {"provider": "native", "api_key": ""}
    assert _split_scene_duration(8.0) == [8.0]
    for duration in (13.0, 15.0, 24.0, 25.0, 37.0, 75.0):
        parts = _split_scene_duration(duration)
        assert abs(sum(parts) - duration) < 0.00001
        assert all(4.0 <= part <= 12.0 for part in parts), (duration, parts)
    assert _video_id({"video_id": "vid-1"}) == "vid-1"
    assert _video_id({"task_id": 42}) == "42"
    assert _video_id({"id": "vid-3"}) == "vid-3"
    assert [agnes_queue_monitor.retry_delay(i) for i in range(1, 7)] == [30.0, 60.0, 120.0, 240.0, 480.0, 960.0]
    assert agnes_queue_monitor.retry_delay(10) == 7200.0
    assert agnes_queue_monitor.retry_delay(1, 75) == 75.0
    with tempfile.TemporaryDirectory() as directory:
        metrics_path = Path(directory) / "queue.json"
        agnes_queue_monitor.record_event("accepted", "agnes-video-2.5-flash", 4, 0.8, timestamp=1796428800, path=metrics_path)
        agnes_queue_monitor.record_event("queue_full", "agnes-video-2.5-flash", 4, 0.2, error_code="503", timestamp=1796428860, path=metrics_path)
        agnes_queue_monitor.record_event("accepted", "agnes-video-2.5-flash", 4, 0.7, timestamp=1796428920, path=metrics_path)
        summary = agnes_queue_monitor.report(path=metrics_path, now=1796429000)
        assert summary["events_total"] == 3
        assert summary["queue_length_available"] is False
        assert summary["best_observed_hours"][0]["attempts"] == 3
        assert summary["best_observed_hours"][0]["acceptance_rate"] == round(2 / 3, 3)

    original_queue_recorder = agnes_renderer._record_queue_event
    agnes_renderer._record_queue_event = lambda *args, **kwargs: None

    # A lost POST response is ambiguous: do not blindly create a duplicate task.
    original_request = agnes_renderer._json_request
    calls = []
    def ambiguous_post(method, url, key, payload=None, timeout=60):
        calls.append(method)
        raise AgnesAPIError("Agnes network error: TimeoutError")
    agnes_renderer._json_request = ambiguous_post
    try:
        try:
            agnes_renderer._create_task("test prompt", 4, "test-key")
            raise AssertionError("Ambiguous Agnes POST unexpectedly succeeded.")
        except AgnesAPIError as exc:
            assert "outcome is unknown" in str(exc)
        assert calls == ["POST"], calls
    finally:
        agnes_renderer._json_request = original_request

    # A 503 may follow acceptance and must never be retried automatically.
    calls = []
    def unavailable_post(method, url, key, payload=None, timeout=60):
        calls.append(method)
        raise AgnesAPIError("Agnes HTTP 503: upstream unavailable", 503)
    agnes_renderer._json_request = unavailable_post
    try:
        try:
            agnes_renderer._create_task("test prompt", 4, "test-key")
            raise AssertionError("Ambiguous Agnes 503 unexpectedly succeeded.")
        except AgnesAPIError as exc:
            assert exc.status == 503 and "outcome is unknown" in str(exc)
        assert calls == ["POST"], calls
    finally:
        agnes_renderer._json_request = original_request

    # Explicit queue-full 503 with data=null and no task ID is a rejected
    # admission and may be retried; generic 503s above remain ambiguous.
    queue_body = json.dumps({
        "code": "Video Query Full",
        "message": "Video Query is full. Please try again later.",
        "data": None,
    }).encode("utf-8")
    queue_error = urllib.error.HTTPError(
        "https://apihub.agnes-ai.com/v1/videos", 503, "Service Unavailable",
        Message(), io.BytesIO(queue_body)
    )
    with patch.object(agnes_renderer.urllib.request, "urlopen", side_effect=queue_error):
        try:
            agnes_renderer._json_request("POST", "https://apihub.agnes-ai.com/v1/videos",
                                         "test-key", {"model": agnes_renderer.MODEL})
            raise AssertionError("Explicit queue-full response unexpectedly succeeded.")
        except AgnesAPIError as exc:
            assert exc.status == 503 and exc.retryable_rejection

    queue_calls = []
    queue_waits = []
    def queue_full_then_success(method, url, key, payload=None, timeout=60):
        queue_calls.append(method)
        if len(queue_calls) <= 2:
            raise AgnesAPIError("Agnes Video Query Full", 503, retryable_rejection=True)
        return {"video_id": "queue-retry-video"}
    with patch.object(agnes_renderer, "_json_request", side_effect=queue_full_then_success), \
         patch.object(agnes_renderer.time, "sleep", return_value=None):
        assert agnes_renderer._create_task(
            "retry queue prompt", 4, "test-key", queue_timeout=None,
            on_queue_wait=lambda attempt, delay, error: queue_waits.append((attempt, delay, error.status))
        ) == "queue-retry-video"
    assert queue_calls == ["POST", "POST", "POST"]
    assert queue_waits == [(1, 30.0, 503), (2, 60.0, 503)]

    # Accepted Agnes tasks keep polling through transient API failures and pending states.
    poll_calls = []
    def pending_then_complete(method, url, key, payload=None, timeout=60):
        poll_calls.append(method)
        if len(poll_calls) == 1:
            raise AgnesAPIError("temporary poll timeout")
        if len(poll_calls) == 2:
            return {"status": "processing"}
        return {"status": "completed", "video_url": "https://cdn.example/polled.mp4"}
    with patch.object(agnes_renderer, "_json_request", side_effect=pending_then_complete), \
         patch.object(agnes_renderer.time, "sleep", return_value=None):
        assert agnes_renderer._poll_task("persistent-task", "test-key") == "https://cdn.example/polled.mp4"
    assert len(poll_calls) == 3

    # An Agnes FIFO slot can be awaited without a fixed timeout.
    from model_queue import model_queue_lock
    with tempfile.TemporaryDirectory() as directory:
        with model_queue_lock("test:agnes:indefinite", timeout=None, root=directory, job_id="test-job"):
            pass

    # The task ledger survives process-context loss and retains task identity.
    with tempfile.TemporaryDirectory() as directory:
        agnes_renderer._save_task_record(directory, "how_scene_01_part_01.mp4", {
            "fingerprint": "prompt-hash", "status": "submitted", "video_id": "agnes-task-123"
        })
        restored = agnes_renderer._load_task_ledger(directory)
        assert restored["how_scene_01_part_01.mp4"]["video_id"] == "agnes-task-123"
        agnes_renderer._update_task_record(directory, "how_scene_01_part_01.mp4", status="complete")
        assert agnes_renderer._load_task_ledger(directory)["how_scene_01_part_01.mp4"]["status"] == "complete"

    assert _result_url({"video_url": "https://cdn.example/video.mp4"}) == "https://cdn.example/video.mp4"
    assert _result_url({"url": "https://cdn.example/video2.mp4"}) == "https://cdn.example/video2.mp4"
    assert _result_url({"metadata": {"url": "https://cdn.example/video3.mp4"}}) == "https://cdn.example/video3.mp4"
    scene = {
        "beat": "The door opens",
        "narration_segment": "Mira slowly opens the ancient door.",
        "visual": {
            "setting": "A stone temple corridor",
            "action": "Mira opens the door",
            "characters": [{"name": "Mira", "design": "A fictional explorer in a dark coat", "action": "pulls the door"}],
            "props": ["bronze key"],
        },
    }
    prompt = _scene_prompt(scene, {"camera": "medium close-up", "camera_move": "slow push-in"}, 0, 1)
    for phrase in ("stone temple corridor", "Mira opens the door", "bronze key", "NO GENERATED AUDIO OR TEXT", "ONE SHOT ONLY", "portrait 3:4", "central safe area"):
        assert phrase.casefold() in prompt.casefold(), (phrase, agnes_renderer.__file__, prompt)
    assert "Continuation segment 1" in _scene_prompt(scene, {}, 0, 2)
    rich_plan = {
        "environment": "A rain-soaked train platform",
        "story_action": "Mira catches the falling brass compass",
        "camera": {"shot": "low-angle close-up", "move": "short tracking move"},
        "visual_style": "grounded cinematic realism",
        "visual_direction": {
            "subjects": [{
                "id": "mira", "kind": "human",
                "description": "same red scarf, short dark hair, weathered green coat",
                "action": "reaches with her left hand"
            }],
            "lighting": {"source": "station lamps", "quality": "soft rain reflections"},
            "composition": {"focus": "compass and Mira's hand"}
        }
    }
    rich_prompt = _scene_prompt(
        {"beat": "The compass falls", "narration_segment": "Mira catches it.",
         "visual": {"action": "Mira catches the falling brass compass"}},
        rich_plan, 0, 1
    )
    for phrase in ("same red scarf", "short tracking move", "station lamps",
                   "compass and Mira's hand", "starting pose", "end state"):
        assert phrase.casefold() in rich_prompt.casefold(), (phrase, rich_prompt)
    assert "Generate one continuous moving-video shot" in rich_prompt
    assert "Create one polished vertical 9:16 cinematic shot" not in rich_prompt
    assert "Final continuation segment" in _scene_prompt(scene, {}, 1, 2)
    default_prompt = _scene_prompt({}, {}, 0, 1)
    assert "clear, story-appropriate atmosphere" in default_prompt
    assert "cinematic, story-specific visual realism" in default_prompt
    assert "central safe area" in default_prompt
    assert "portrait 3:4" in default_prompt
    assert "9:16 vertical crop" in default_prompt
    assert "3D animation" not in default_prompt
    assert "silent visual footage" in default_prompt
    assert "DO NOT REWRITE IT" in default_prompt

    # The API request must match Agnes' supported native vertical aspect ratio.
    original_request = agnes_renderer._json_request
    captured_payloads = []
    def capture_video_request(method, url, key, payload=None, timeout=60):
        captured_payloads.append(payload)
        return {"video_id": "vertical-video-test"}
    agnes_renderer._json_request = capture_video_request
    try:
        assert agnes_renderer._create_task("vertical prompt", 4, "test-key") == "vertical-video-test"
    finally:
        agnes_renderer._json_request = original_request
    assert captured_payloads[0]["aspect_ratio"] == "3:4"
    agnes_renderer._record_queue_event = original_queue_recorder


def run_workflow_contract_tests() -> None:
    assert renderer_for_workflow("how") == OSATURA_RENDERER
    assert renderer_for_workflow("whatif") == OSATURA_RENDERER
    assert renderer_for_workflow("creator", "An") == OSATURA_RENDERER
    assert renderer_for_workflow("creator", "Ag") == AGNES_RENDERER
    assert callable(agnes_renderer.render_agnes_workflow_clips)
    renderer_source = Path(agnes_renderer.__file__).read_text(encoding="utf-8")
    assert "_submit_or_resume_task" in renderer_source
    assert "agnes_task_ledger.json" in renderer_source
    assert '"prompt": str(prompt)' in renderer_source
    assert '"prompt_sha256": hashlib.sha256(str(prompt).encode("utf-8")).hexdigest()' in renderer_source
    assert "submission_rejected" in renderer_source
    assert "retryable_rejection" in renderer_source
    assert "agnes_queue_monitor.retry_delay" in renderer_source
    assert "agnes_queue_monitor.record_event" in renderer_source
    assert "def _record_queue_event" in renderer_source
    assert '"aspect_ratio": "3:4"' in renderer_source
    assert "MYTHVEIL_AGNES_MODEL" in renderer_source
    assert "force_original_aspect_ratio=decrease" in renderer_source
    assert "gblur=sigma=28" in renderer_source
    assert "exc.status != 429" in renderer_source
    assert "queue_timeout=None" in renderer_source
    assert "poll_timeout=None" in renderer_source
    assert "timeout=None, job_id=job_id" in renderer_source
    assert "on_queue_wait=persist_queue_wait" in renderer_source
    assert "time.monotonic() + 1800" not in renderer_source
    assert "last_submit" not in renderer_source

    sample = {
        "title": "Agnes independent workflow contract",
        "scenes": [{
            "narration_segment": "Water flows through the old stone aqueduct.",
            "environment": "A historic Roman aqueduct beside a river",
            "mood": "curious and cinematic",
            "story_action": "Water flows through the stone arch.",
            "background_props": ["stone arch", "flowing water"],
            "visual_direction": {
                "subjects": [],
                "camera": {"shot": "wide", "move": "slow push-in"},
                "composition": {},
                "lighting": {},
                "transition_out": {"type": "cut"},
            },
        }],
    }
    for module in (how_pipeline, whatif_pipeline, why_pipeline):
        plan = module._plan(sample, 60.0)
        assert len(plan["scenes"]) == 1
        assert plan["scenes"][0]["duration_seconds"] == 60.0
        source = Path(module.__file__).read_text(encoding="utf-8")
        assert "render_special_workflow_clips" in source
        assert "ensure_special_renderer_available" in source
        assert "special_renderer_for" in source
        assert "render_agnes_workflow_clips" not in source
        assert "pipeline.osatura_renderer" not in source
    bot = (ROOT / "creator" / "bot.py").read_text(encoding="utf-8")
    for name in ("_how_render_task", "_whatif_render_task"):
        start = bot.index("async def " + name + "(")
        end = bot.index("\n\nasync def ", start + 10)
        handler = bot[start:end]
        assert "send_video" in handler
        assert "record_creator_delivery" in handler
        assert '"review_delivery_status"] = "uncertain"' in handler
    assert "renderer_label = video_provider_label(" in bot
    assert "Entering the \" + renderer_label + \" queue" in bot
    assert "How special-workflow video rendering or delivery failed." in bot
    assert "What If special-workflow video rendering or delivery failed." in bot
    assert "how_special_render" in bot and "whatif_special_render" in bot
    for module in (how_pipeline, whatif_pipeline, why_pipeline):
        source = Path(module.__file__).read_text(encoding="utf-8")
        assert "render_special_workflow_clips" in source
        assert "render_agnes_workflow_clips" not in source
        assert "pipeline.osatura_renderer" not in source
    print("PASS: How, What If and Why use a replaceable special-renderer adapter, freeze their own generator, and retain Telegram review delivery with no-resend-on-uncertain protection.")


if __name__ == "__main__":
    run_tests()
    print("PASS: Agnes adapter settings, task IDs, ambiguous-submit safety, result URLs, scene prompts and duration splitting.")
    run_workflow_contract_tests()
