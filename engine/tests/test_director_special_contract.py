import unittest

from pipeline.director_special_renderer import (
    SPECIAL_NATIVE_B10_READY,
    compile_special_director_plan,
)
from pipeline.special_renderer_registry import ensure_special_renderer_available


def sample_plan():
    return {
        "schema_version": 1,
        "title": "A small everyday discovery",
        "premise": "A person notices a simple cause-and-effect mechanism.",
        "cast": [{"id": "person_a", "character": "person_a"}],
        "scenes": [{
            "id": "opening_scene",
            "duration_seconds": 90,
            "location": "A quiet apartment kitchen",
            "characters": ["person_a"],
            "actions": [{
                "character": "person_a", "type": "walk",
                "start_seconds": 0, "end_seconds": 20,
                "detail": "Walks to the counter and examines the object."
            }],
            "caption": "A small change starts it",
            "camera": "push_in",
            "environment": {"setting": "A bright, lived-in kitchen"},
            "props": []
        }]
    }


class DirectorSpecialContractTests(unittest.TestCase):
    def test_special_plan_is_required_and_retimed_to_measured_audio(self):
        plan = compile_special_director_plan({"director_plan": sample_plan()}, 120)
        self.assertEqual(plan["duration_seconds"], 120)
        self.assertEqual(plan["scenes"][0]["duration_seconds"], 120)
        self.assertEqual(plan["scenes"][0]["actions"][0]["end_seconds"], 26.667)

    def test_special_plan_never_infers_actions_from_narration(self):
        with self.assertRaisesRegex(ValueError, "explicit top-level director_plan"):
            compile_special_director_plan({"narration": "A story without action data."}, 120)

    def test_special_renderer_stays_closed_until_hosted_render_review(self):
        self.assertFalse(SPECIAL_NATIVE_B10_READY)
        with self.assertRaisesRegex(RuntimeError, "paused"):
            ensure_special_renderer_available("how", "An")


if __name__ == "__main__":
    unittest.main()
