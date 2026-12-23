import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pipeline.director_special_renderer import (
    SPECIAL_NATIVE_B10_READY, render_director_workflow_clips,
)


def valid_plan():
    return {
        "schema_version": 1,
        "title": "A small promise",
        "premise": "A friend helps another friend.",
        "cast": [{"id": "nova", "character": "nova"}],
        "scenes": [{
            "id": "morning", "duration_seconds": 8, "location": "quiet room",
            "characters": ["nova"],
            "actions": [{"character": "nova", "type": "gesture",
                         "start_seconds": 1, "end_seconds": 3}],
            "caption": "Small things matter.",
        }],
    }


class DirectorSpecialRendererTests(unittest.TestCase):
    def test_special_adapter_uses_hosted_director_with_independent_assets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            narration = root / "narration.wav"
            timeline = root / "timeline.json"
            subtitles = root / "words.ass"
            for path in (narration, timeline, subtitles):
                path.write_bytes(b"verified-test-asset" * 10)
            returned = root / "hosted_telegram.mp4"
            returned.write_bytes(b"verified-video")
            calls = []
            def dispatch(job_id, engine, plan, output_dir, **kwargs):
                calls.append((job_id, engine, plan, kwargs))
                return {"telegram_video": str(returned)}
            stages = []
            def materialize(payload, job_id, audio, destination):
                destination.mkdir(parents=True, exist_ok=True)
            script = {"narration": "A short approved transcript.",
                      "director_native_project": {"scene_source": "def build_scene(project_root, runtime_source):\n    return None\n"}}
            with patch("pipeline.director_special_renderer.normalize_native_payload",
                       return_value={"manifest": {"job_id": "special_how_test"}, "scene_source": "source"}), \
                 patch("pipeline.director_special_renderer.validate_native_payload",
                       side_effect=lambda payload, job_id: payload), \
                 patch("pipeline.director_special_renderer.materialize_native_project",
                       side_effect=materialize), \
                 patch("pipeline.director_special_renderer._verify_special_render", return_value={"duration_seconds": 120}), \
                 patch("pipeline.director_special_renderer.dispatch_and_download", side_effect=dispatch):
                concat = render_director_workflow_clips(
                    "workflow_job_123", "how", script,
                    valid_plan(), root / "render",
                    stage_callback=lambda *args: stages.append(args),
                    assets={"narration_audio": narration, "audio_timeline": timeline,
                            "word_subtitles": subtitles},
                )
            self.assertFalse(SPECIAL_NATIVE_B10_READY)
            self.assertEqual(len(calls), 1)
            self.assertEqual(calls[0][1], "director")
            self.assertTrue(calls[0][0].startswith("special_how_"))
            self.assertEqual(set(calls[0][3]["assets"]),
                             {"narration_audio", "audio_timeline", "word_subtitles"})
            self.assertTrue(Path(calls[0][3]["native_project_path"]).is_dir())
            self.assertTrue(Path(concat).is_file())
            self.assertIn("director_special_clip_001.mp4", Path(concat).read_text())
            self.assertTrue(Path(concat).read_text().endswith("\n"))
            self.assertEqual(len(stages), 2)

    def test_special_adapter_rejects_missing_measured_timeline(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            narration = root / "narration.wav"
            subtitles = root / "words.ass"
            narration.write_bytes(b"x" * 100)
            subtitles.write_bytes(b"x" * 100)
            with self.assertRaisesRegex(ValueError, "assets"):
                render_director_workflow_clips(
                    "workflow_job_123", "why",
                    {"narration": "Approved."}, valid_plan(), root / "render",
                    assets={"narration_audio": narration, "word_subtitles": subtitles},
                )


if __name__ == "__main__":
    unittest.main()
