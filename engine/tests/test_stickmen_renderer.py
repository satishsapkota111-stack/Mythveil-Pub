import unittest

from PIL import ImageChops

from pipeline.stickmen_renderer import _scene_frame, WIDTH, HEIGHT, FPS


class StickmenRendererTests(unittest.TestCase):
    def test_portrait_canvas_contract(self):
        frame = _scene_frame({
            "duration_seconds": 4.0,
            "environment": "classroom",
            "story_action": "A student discovers the answer",
            "background_props": ["desk"],
            "character_tracks": [{
                "expression": "happy",
                "action": "walks forward and waves",
                "keyframes": [
                    {"t": 0.0, "x": 0.30, "y": 0.76, "pose": "walk", "action": "walk"},
                    {"t": 1.0, "x": 0.65, "y": 0.76, "pose": "wave", "action": "wave"},
                ],
            }],
        }, 0.5)
        self.assertEqual(frame.size, (WIDTH, HEIGHT))
        self.assertEqual((WIDTH, HEIGHT), (720, 1280))
        self.assertEqual(FPS, 24)

    def test_character_motion_changes_frames(self):
        scene = {
            "duration_seconds": 4.0,
            "environment": "outdoor",
            "story_action": "The character runs",
            "character_tracks": [{
                "expression": "surprised",
                "action": "run",
                "keyframes": [
                    {"t": 0.0, "x": 0.25, "y": 0.76, "pose": "walk", "action": "walk"},
                    {"t": 1.0, "x": 0.75, "y": 0.76, "pose": "run", "action": "run"},
                ],
            }],
        }
        first = _scene_frame(scene, 0.1)
        later = _scene_frame(scene, 3.0)
        self.assertIsNotNone(ImageChops.difference(first, later).getbbox())

    def test_empty_scene_still_renders_environment(self):
        frame = _scene_frame({"duration_seconds": 2, "environment": "plain"}, 0.0)
        self.assertEqual(frame.mode, "RGB")
        self.assertEqual(frame.size, (720, 1280))


if __name__ == "__main__":
    unittest.main()
