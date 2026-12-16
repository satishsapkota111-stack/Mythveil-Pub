"""Stickmen-style clip adapter for How, What If and Why workflows."""
from __future__ import annotations

import subprocess
from pathlib import Path

from pipeline.stickmen_renderer import _scene_frame, WIDTH, HEIGHT, FPS


def _quote(path: Path) -> str:
    value = str(path.resolve())
    if "\n" in value or "\r" in value:
        raise ValueError("Unsafe newline in Stickmen clip path.")
    return "file '" + value.replace("'", "'\\''") + "'"


def render_stickmen_workflow_clips(job_id, workflow, script, plan, render_dir, stage_callback=None):
    name = str(workflow).casefold().replace("_", "")
    if name not in {"how", "whatif", "why"}:
        raise ValueError("Unsupported Stickmen special workflow.")
    scenes = plan.get("scenes") if isinstance(plan, dict) else None
    if not isinstance(scenes, list) or not scenes:
        raise ValueError("Stickmen special workflow has no scene plan.")
    root = Path(render_dir).expanduser()
    if root.is_symlink():
        raise PermissionError("Unsafe Stickmen render directory.")
    root.mkdir(parents=True, exist_ok=True)
    ffmpeg = "ffmpeg"
    clips = []
    for index, scene in enumerate(scenes, 1):
        seconds = float(scene.get("duration_seconds", 0))
        if seconds <= 0:
            raise ValueError("Stickmen special scene duration must be positive.")
        output = root / f"scene_{index:03d}.mp4"
        command = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
                   "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", f"{WIDTH}x{HEIGHT}",
                   "-r", str(FPS), "-i", "-", "-an", "-c:v", "libx264",
                   "-preset", "veryfast", "-crf", "21", "-pix_fmt", "yuv420p",
                   "-movflags", "+faststart", str(output)]
        proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                                stderr=subprocess.PIPE)
        try:
            for frame in range(max(1, round(seconds * FPS))):
                proc.stdin.write(_scene_frame(scene, frame / FPS).tobytes())
            proc.stdin.close()
            error = proc.stderr.read().decode("utf-8", "replace")
            status = proc.wait(timeout=max(120, int(seconds * 3)))
            if status:
                raise RuntimeError(f"Stickmen scene {index} failed: {error[-1000:]}")
        except Exception:
            if proc.poll() is None:
                proc.kill()
            raise
        if not output.is_file() or output.stat().st_size < 1024:
            raise RuntimeError(f"Stickmen scene {index} did not produce a valid clip.")
        clips.append(output)
        if stage_callback:
            stage_callback(job_id, "render", "running",
                           f"Stickmen is animating {name.title()} scene {index} of {len(scenes)}.")
    manifest = root / "special_workflow_concat.txt"
    temp = root / "special_workflow_concat.txt.tmp"
    if manifest.is_symlink() or temp.is_symlink():
        raise PermissionError("Unsafe Stickmen concat manifest.")
    temp.write_text("\n".join(_quote(path) for path in clips) + "\n", encoding="utf-8")
    temp.replace(manifest)
    return manifest
