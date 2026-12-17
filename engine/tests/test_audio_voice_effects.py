"""Isolated contracts for the production audio and animation handoff."""
import ast
import hashlib
import unittest
from pathlib import Path

# File lives at <repo>/engine/tests; parents[2] is the repository root.
ROOT = Path(__file__).resolve().parents[2]
PRODUCTION = ROOT / "engine" / "pipeline" / "production.py"
ANIMATION = ROOT / "engine" / "pipeline" / "animation_2d.py"


def _load_voice_helpers():
    source = PRODUCTION.read_text(encoding="utf-8")
    tree = ast.parse(source)
    names = {"_character_voice_effects", "_speech_filter_chain", "_spoken_pause_seconds"}
    nodes = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    namespace = {"hashlib": hashlib, "NARRATION_SPEED_FACTOR": 1.05}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(PRODUCTION), "exec"), namespace)
    return namespace


class AudioAnimationHandoffTests(unittest.TestCase):
    def test_character_voice_profiles_are_stable_and_distinct(self):
        helpers = _load_voice_helpers()
        effects = helpers["_character_voice_effects"]
        mira = effects("mira")
        kai = effects("kai")
        self.assertEqual(mira, effects("mira"))
        self.assertNotEqual(mira, kai)
        self.assertTrue(0.97 <= mira["pitch_ratio"] <= 1.04)
        self.assertTrue(1.02 <= mira["speed_factor"] <= 1.06)

    def test_character_filter_changes_pitch_and_preserves_requested_speed(self):
        helpers = _load_voice_helpers()
        chain, recorded = helpers["_speech_filter_chain"]("mira")
        self.assertEqual(recorded, helpers["_character_voice_effects"]("mira"))
        self.assertIn("asetrate=22050*", chain)
        self.assertIn("aresample=22050", chain)
        self.assertGreaterEqual(float(chain.rsplit("atempo=", 1)[1]), 1.0)
        self.assertIn("atempo=", chain)

    def test_narrator_keeps_five_percent_speed_increase(self):
        helpers = _load_voice_helpers()
        chain, recorded = helpers["_speech_filter_chain"](None)
        self.assertIn("aresample=22050", chain)
        self.assertTrue(chain.endswith("atempo=1.0500"))
        self.assertIsNone(recorded)

    def test_speech_pauses_keep_dialogue_lively(self):
        pause = _load_voice_helpers()["_spoken_pause_seconds"]
        self.assertEqual(pause("Really?", "character", "character"), 0.38)
        self.assertEqual(pause("That is true.", "narrator", "narrator"), 0.30)
        self.assertEqual(pause("Wait,", "character", "character"), 0.16)
        self.assertEqual(pause("Hello.", "narrator", "character"), 0.44)

    def test_animation_plan_uses_measured_audio_and_exact_dialogue(self):
        source = ANIMATION.read_text(encoding="utf-8")
        tree = ast.parse(source)
        functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
        self.assertIn("_dialogue_intervals", functions)
        self.assertIn("build_animation_plan", functions)
        self.assertIn('"start_seconds"', source)
        self.assertIn('"end_seconds"', source)
        self.assertIn('"dialogue_lines"', source)
        self.assertIn('"speaker_id"', source)
        self.assertIn('"text": spoken_text[:500]', source)
        self.assertIn('"speaking_intervals": speaking_intervals or []', source)

    def test_audio_timeline_schema_is_version_three(self):
        source = PRODUCTION.read_text(encoding="utf-8")
        self.assertIn("AUDIO_TIMELINE_SCHEMA_VERSION = 3", source)


if __name__ == "__main__":
    unittest.main(verbosity=2)
