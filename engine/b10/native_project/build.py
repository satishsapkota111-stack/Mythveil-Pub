"""Generic launcher for story-authored native B10 Director projects.

The launcher is reusable; the scene module is deliberately story-specific and must
use the pinned B10 project-local rig, performance, drawing, camera and finish APIs.
There is no generic stick-figure compositor fallback.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import shutil
import subprocess
import sys
import time
import wave
from pathlib import Path

from PIL import Image, ImageDraw

PINNED_COMMIT = "8830d6d0a7372e00a848d8fb5939072a97307e1"
EXPECTED_WIDTH, EXPECTED_HEIGHT, EXPECTED_FPS = 1080, 1920, 60
SCHEMA = "mythveil-b10-native-project/1"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def load_manifest(root: Path) -> dict:
    manifest_path = root / "manifest.json"
    if root.is_symlink() or not manifest_path.is_file() or manifest_path.is_symlink():
        raise SystemExit("Native B10 project must contain a regular manifest.json.")
    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    if data.get("schema") != SCHEMA:
        raise SystemExit("Unsupported native B10 project schema.")
    if data.get("source_runtime", {}).get("commit") != PINNED_COMMIT:
        raise SystemExit("Native B10 project must pin the approved upstream Director commit.")
    if (data.get("width"), data.get("height"), data.get("fps")) != (
        EXPECTED_WIDTH, EXPECTED_HEIGHT, EXPECTED_FPS
    ):
        raise SystemExit("Native B10 output must remain 1080x1920 at 60 fps.")
    duration = data.get("duration_seconds")
    if isinstance(duration, bool) or not isinstance(duration, (int, float)) or not 1 <= duration <= 180:
        raise SystemExit("Native B10 duration must be between 1 and 180 seconds.")
    for key in ("title", "job_id", "project_id", "language"):
        if not str(data.get(key) or "").strip():
            raise SystemExit("Native B10 manifest is missing " + key)
    for key in ("semantic_beats", "captions", "camera_plan"):
        if not isinstance(data.get(key), list) or not data[key]:
            raise SystemExit("Native B10 manifest needs a non-empty " + key + " list.")
    if not isinstance(data.get("contact_plan"), list):
        raise SystemExit("Native B10 contact_plan must be a list; it may be empty when the story has no contacts.")
    if data.get("language") != "en":
        raise SystemExit("Mythveil Director production projects must be English.")
    duration = float(data["duration_seconds"])
    beats = data["semantic_beats"]
    beat_ids = [str(item.get("id") or "") for item in beats if isinstance(item, dict)]
    if len(beat_ids) != len(beats) or any(not item for item in beat_ids) or len(set(beat_ids)) != len(beat_ids):
        raise SystemExit("Native B10 semantic beats need unique stable IDs.")
    ordered = sorted(beats, key=lambda item: float(item.get("start", -1)))
    cursor = 0.0
    for beat in ordered:
        start, end = float(beat.get("start", -1)), float(beat.get("end", -1))
        if abs(start-cursor) > 0.05 or not start < end <= duration:
            raise SystemExit("Native B10 semantic beats must cover the complete timeline without gaps or overlaps.")
        for field in ("trigger", "action", "consequence"):
            if not str(beat.get(field) or "").strip():
                raise SystemExit("Every semantic beat must define " + field + ".")
        cursor = end
    if abs(cursor-duration) > 0.05:
        raise SystemExit("Native B10 semantic beats do not cover the ending.")
    for collection in ("captions", "camera_plan", "contact_plan"):
        seen = set()
        for item in data[collection]:
            if not isinstance(item, dict) or not str(item.get("id") or "") or item["id"] in seen:
                raise SystemExit(collection + " entries need unique stable IDs.")
            seen.add(item["id"])
            start, end = float(item.get("start", -1)), float(item.get("end", -1))
            if not 0 <= start < end <= duration:
                raise SystemExit(collection + " entries must have valid in-range start/end times.")
    return data


def load_scene(root: Path, runtime_source: Path):
    common = runtime_source / "common"
    required = (
        common / "drawing.py", common / "actor.py", common / "poses.py",
        common / "finish.py", runtime_source / "performance.py",
        runtime_source / "walk.py", runtime_source / "backgrounds.py",
        common / "assets" / "fonts" / "Poppins-Bold.ttf",
    )
    missing = [str(p) for p in required if not p.is_file() or p.is_symlink()]
    if missing:
        raise SystemExit("Pinned B10 project runtime incomplete: " + ", ".join(missing))
    sys.path.insert(0, str(common))
    sys.path.insert(0, str(runtime_source))
    source = root / "scene.py"
    if source.is_symlink() or not source.is_file():
        raise SystemExit("Native B10 project needs its own story-authored scene.py.")
    spec = importlib.util.spec_from_file_location("mythveil_native_b10_scene", source)
    if spec is None or spec.loader is None:
        raise SystemExit("Unable to load native B10 scene module.")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    factory = getattr(module, "build_scene", None)
    if not callable(factory):
        raise SystemExit("scene.py must expose build_scene(project_root, runtime_source).")
    scene = factory(root, runtime_source)
    if not callable(getattr(scene, "frame", None)):
        raise SystemExit("Native B10 scene object must expose frame(time_seconds, width).")
    return scene


def validate(root: Path, runtime_source: Path):
    manifest = load_manifest(root)
    scene = load_scene(root, runtime_source)
    duration = float(manifest["duration_seconds"])
    checks = sorted(set([0.0, duration * .1, duration * .25, duration * .5,
                         duration * .75, duration * .9, max(0.0, duration - 1/60)]))
    for t in checks:
        frame = scene.frame(t, EXPECTED_WIDTH)
        if not isinstance(frame, Image.Image) or frame.size != (EXPECTED_WIDTH, EXPECTED_HEIGHT):
            raise SystemExit(f"Native B10 frame contract failed at {t:.3f}s.")
    return {"status":"native_scene_validated", "checkpoints":checks,
            "frames":round(duration*EXPECTED_FPS), "fps":EXPECTED_FPS}


def render(root: Path, runtime_source: Path, output: Path):
    manifest = load_manifest(root)
    scene = load_scene(root, runtime_source)
    duration = float(manifest["duration_seconds"])
    audio_path = root / "audio" / "mix.wav"
    if audio_path.is_symlink() or not audio_path.is_file():
        raise SystemExit("Native B10 project must provide its original project-local audio/mix.wav.")
    audio_manifest = manifest.get("audio") or {}
    stem_names = audio_manifest.get("stems", [])
    if not isinstance(stem_names, list):
        raise SystemExit("Native B10 audio stems must be a list.")
    audio_files = ["mix.wav"] + [str(name) for name in stem_names]
    audio_fingerprints = {}
    for name in audio_files:
        relative = Path(name)
        if relative.is_absolute() or len(relative.parts) != 1 or relative.suffix.lower() != ".wav":
            raise SystemExit("Native B10 audio stem names must be simple WAV filenames.")
        stem_path = root / "audio" / relative.name
        if stem_path.is_symlink() or not stem_path.is_file():
            raise SystemExit("Missing or unsafe native B10 audio stem: " + name)
        with wave.open(str(stem_path), "rb") as wav:
            if (wav.getframerate(), wav.getnchannels(), wav.getsampwidth()) != (48000, 2, 2):
                raise SystemExit("Native B10 stems must be 48 kHz stereo signed 16-bit PCM.")
            if abs(wav.getnframes()/48000-duration) > .03:
                raise SystemExit("Native B10 stem duration must match the authored scene timeline: " + name)
        audio_fingerprints[name] = {"sha256":sha256(stem_path),"bytes":stem_path.stat().st_size}
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        output.unlink()
    command = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", "1080x1920",
        "-r", "60", "-i", "pipe:0", "-i", str(audio_path),
        "-map", "0:v:0", "-map", "1:a:0",
        "-c:v", "libx264", "-threads", "2", "-preset", "medium", "-crf", "17",
        "-pix_fmt", "yuv420p", "-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2",
        "-t", str(duration), "-movflags", "+faststart", str(output)
    ]
    started = time.time()
    with subprocess.Popen(command, stdin=subprocess.PIPE) as proc:
        try:
            for index in range(round(duration*60)):
                frame = scene.frame(index/60, 1080)
                if not isinstance(frame, Image.Image) or frame.size != (1080,1920):
                    raise RuntimeError(f"Native B10 frame contract failed at frame {index}.")
                proc.stdin.write(frame.convert("RGB").tobytes())
                if index % 180 == 0:
                    print(f"Native B10 {index/60:.1f}/{duration:.1f}s", flush=True)
            proc.stdin.close()
        except Exception:
            if proc.stdin and not proc.stdin.closed:
                proc.stdin.close()
            proc.kill()
            proc.wait()
            raise
        if proc.wait() != 0:
            raise SystemExit("Native B10 FFmpeg encoding failed.")
    probe = json.loads(subprocess.check_output([
        "ffprobe","-v","error","-show_entries",
        "stream=codec_type,codec_name,width,height,r_frame_rate,sample_rate,channels",
        "-show_entries","format=duration","-of","json",str(output)
    ], text=True))
    video = next((s for s in probe.get("streams",[]) if s.get("codec_type")=="video"),None)
    audio = next((s for s in probe.get("streams",[]) if s.get("codec_type")=="audio"),None)
    actual_duration = float(probe.get("format",{}).get("duration",0))
    if not video or (video.get("codec_name"),video.get("width"),video.get("height"),video.get("r_frame_rate")) != ("h264",1080,1920,"60/1"):
        raise SystemExit("Native B10 encoded video failed H.264 portrait/60fps verification.")
    if not audio or (audio.get("codec_name"),audio.get("sample_rate"),audio.get("channels")) != ("aac","48000",2):
        raise SystemExit("Native B10 encoded audio failed AAC 48kHz stereo verification.")
    if abs(actual_duration-duration) > .15:
        raise SystemExit("Native B10 encoded duration differs from the authored timeline.")
    times = sorted(set([.1, duration*.2, duration*.4, duration*.6, duration*.8, max(.1,duration-.1)]))
    thumbs = []
    for t in times:
        frame = scene.frame(t, 270).convert("RGB")
        thumbs.append((t, frame))
    sheet = Image.new("RGB",(270*3, (480+24)*2),"#17212b")
    draw = ImageDraw.Draw(sheet)
    for i,(t,frame) in enumerate(thumbs):
        x=(i%3)*270; y=(i//3)*504
        sheet.paste(frame.resize((270,480),Image.Resampling.LANCZOS),(x,y+24))
        draw.text((x+8,y+6),f"{t:.2f}s",fill="white")
    sheet.save(root/"contact-sheet.jpg",quality=94)
    report = {
        "job_id":manifest["job_id"], "project_id":manifest["project_id"],
        "engine":"director_b10_native_scene", "engine_commit":PINNED_COMMIT,
        "status":"rendered_pending_human_review", "title":manifest["title"],
        "duration_seconds":actual_duration, "fps":60, "width":1080, "height":1920,
        "frames":round(duration*60), "semantic_beats":manifest["semantic_beats"],
        "captions":manifest["captions"], "camera_plan":manifest["camera_plan"],
        "contact_plan":manifest["contact_plan"], "audio":{"mix":"audio/mix.wav",
        "sha256":sha256(audio_path),"sample_rate":48000,"channels":2,"stems":audio_fingerprints,
        "source":"project-authored native B10 mix","final_encoded_listening":"not_checked"},
        "project_manifest_sha256":sha256(root/"manifest.json"),
        "scene_source_sha256":sha256(root/"scene.py"),
        "output":{"file":output.name,"bytes":output.stat().st_size,"sha256":sha256(output)},
        "ffprobe":probe, "render_seconds":round(time.time()-started,2),
        "human_review":{"visual_playback":"not_checked","final_audio_listening":"not_checked",
                        "approval":"pending"}
    }
    (root/"render-report.json").write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
    return report


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--project-root",type=Path,required=True)
    parser.add_argument("--runtime-source",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--validate",action="store_true")
    args=parser.parse_args()
    if args.validate:
        print(json.dumps(validate(args.project_root,args.runtime_source),indent=2))
    else:
        print(json.dumps(render(args.project_root,args.runtime_source,args.output),indent=2))


if __name__=="__main__":
    main()
