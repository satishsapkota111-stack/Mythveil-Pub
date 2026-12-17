"""End-to-end smoke test: animate a speaking Stickmen character and mux processed speech audio."""
import ast
import hashlib
import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from pipeline.stickmen_renderer import _scene_frame, FPS, WIDTH, HEIGHT

ROOT = Path(__file__).resolve().parents[2]
PRODUCTION = ROOT / "engine" / "pipeline" / "production.py"


def _voice_filter(speaker_id):
    source = PRODUCTION.read_text(encoding="utf-8")
    tree = ast.parse(source)
    wanted = {"_character_voice_effects", "_speech_filter_chain"}
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in wanted]
    namespace = {"hashlib": hashlib, "NARRATION_SPEED_FACTOR": 1.05}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(PRODUCTION), "exec"), namespace)
    return namespace["_speech_filter_chain"](speaker_id)[0]


class StickmenAudioVideoSmokeTests(unittest.TestCase):
    def test_speaking_character_renders_video_with_processed_dialogue_audio(self):
        for executable in ("ffmpeg", "ffprobe", "espeak-ng"):
            self.assertIsNotNone(shutil.which(executable), f"Required executable missing: {executable}")

        duration = 2.8
        speaker = "mira"
        spoken_text = "Hello! I have something important to explain."
        scene = {
            "duration_seconds": duration,
            "environment": "classroom",
            "story_action": "A character explains an idea",
            "character_tracks": [{
                "character_id": speaker,
                "expression": "happy",
                "action": "speaks and gestures",
                "speaking_intervals": [{"start": 0.07, "end": 0.91}],
                "keyframes": [
                    {"t": 0.0, "x": 0.5, "y": 0.76, "pose": "talk", "action": "speaks"},
                    {"t": 0.55, "x": 0.62, "y": 0.76, "pose": "wave", "action": "waves"},
                ],
            }],
            "dialogue_lines": [{
                "speaker_id": speaker, "text": spoken_text,
                "start": 0.07, "end": 0.91,
            }],
        }

        with tempfile.TemporaryDirectory(prefix="mythveil-av-smoke-") as temp:
            work = Path(temp)
            frames = work / "frames"
            frames.mkdir()
            for index in range(round(duration * FPS)):
                frame = _scene_frame(scene, index / FPS)
                self.assertEqual(frame.size, (WIDTH, HEIGHT))
                frame.save(frames / f"frame_{index:04d}.png")

            source_wav = work / "dialogue-source.wav"
            processed_wav = work / "dialogue-processed.wav"
            silent_video = work / "stickmen-silent.mp4"
            output_dir = ROOT / "artifacts"
            output_dir.mkdir(exist_ok=True)
            output_video = output_dir / "stickmen-audio-video-smoke.mp4"

            subprocess.run(
                ["espeak-ng", "-v", "en-us", "-s", "155", "-w", str(source_wav), spoken_text],
                check=True, capture_output=True, text=True,
            )
            audio_filter = _voice_filter(speaker) + f",apad,atrim=duration={duration}"
            subprocess.run([
                "ffmpeg", "-y", "-loglevel", "error", "-i", str(source_wav),
                "-af", audio_filter, "-ar", "22050", str(processed_wav),
            ], check=True, capture_output=True, text=True)
            subprocess.run([
                "ffmpeg", "-y", "-loglevel", "error", "-framerate", str(FPS),
                "-i", str(frames / "frame_%04d.png"), "-c:v", "libx264",
                "-pix_fmt", "yuv420p", "-t", str(duration), str(silent_video),
            ], check=True, capture_output=True, text=True)
            subprocess.run([
                "ffmpeg", "-y", "-loglevel", "error", "-i", str(silent_video),
                "-i", str(processed_wav), "-map", "0:v:0", "-map", "1:a:0",
                "-c:v", "copy", "-c:a", "aac", "-shortest", str(output_video),
            ], check=True, capture_output=True, text=True)

            probe = subprocess.run([
                "ffprobe", "-v", "error", "-show_entries", "stream=codec_type,width,height",
                "-show_entries", "format=duration", "-of", "json", str(output_video),
            ], check=True, capture_output=True, text=True)
            metadata = json.loads(probe.stdout)
            stream_types = {stream["codec_type"] for stream in metadata["streams"]}
            self.assertEqual(stream_types, {"video", "audio"})
            video_stream = next(s for s in metadata["streams"] if s["codec_type"] == "video")
            self.assertEqual((video_stream["width"], video_stream["height"]), (WIDTH, HEIGHT))
            self.assertGreater(float(metadata["format"]["duration"]), 2.0)
            self.assertTrue(output_video.is_file())
            self.assertGreater(output_video.stat().st_size, 10000)


if __name__ == "__main__":
    unittest.main(verbosity=2)
