"""Mythveil's native Stickmen-style renderer.

This is an independent implementation of the visual style approved for Mythveil.
It does not import the upstream Stickmen repository or its Ollama planner; Mythveil's
approved scripts and animation plans remain the source of story content.
"""
from __future__ import annotations

import json
import math
import os
import re
import subprocess
import textwrap
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

WIDTH, HEIGHT, FPS = 720, 1280, 24
BACKGROUND = {
    "classroom": ("#F8F1DC", "#B7793D"),
    "office": ("#E8EEF4", "#718096"),
    "home": ("#F7E8D8", "#A66A45"),
    "outdoor": ("#B9E4F4", "#68A85A"),
    "plain": ("#F3F5F7", "#CBD5E1"),
}


def _font(size: int):
    for name in ("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
                 "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf"):
        if Path(name).is_file():
            return ImageFont.truetype(name, size)
    return ImageFont.load_default()


def _background(draw, setting: str, t: float):
    words = setting.casefold()
    key = next((k for k in ("classroom", "office", "home", "outdoor") if k in words), "plain")
    wall, floor = BACKGROUND[key]
    horizon = int(HEIGHT * .76)
    draw.rectangle((0, 0, WIDTH, horizon), fill=wall)
    draw.rectangle((0, horizon, WIDTH, HEIGHT), fill=floor)
    draw.line((0, horizon, WIDTH, horizon), fill="#475569", width=5)
    if key == "classroom":
        draw.rounded_rectangle((95, 120, 625, 390), radius=18, fill="#14532D", outline="#854D0E", width=18)
        draw.text((130, 170), "★  LEARN  ★", font=_font(34), fill="#F0FDF4")
    elif key == "office":
        draw.rectangle((70, 150, 270, 430), fill="#BAE6FD", outline="#334155", width=10)
        draw.line((170, 150, 170, 430), fill="#334155", width=6)
        draw.line((70, 290, 270, 290), fill="#334155", width=6)
        draw.rectangle((390, 560, 680, 600), fill="#64748B")
    elif key == "home":
        draw.rounded_rectangle((55, 590, 340, 790), radius=36, fill="#2563EB")
        draw.rectangle((85, 520, 310, 650), fill="#1D4ED8")
    elif key == "outdoor":
        for x, y in ((110, 500), (600, 450)):
            draw.rectangle((x-12, y, x+12, horizon), fill="#854D0E")
            draw.ellipse((x-95, y-150, x+95, y+45), fill="#16A34A")
        sx = int(580 + 18 * math.sin(t * .3))
        draw.ellipse((sx-48, 70, sx+48, 166), fill="#FACC15")


def _pose(action: str, t: float):
    a = action.casefold()
    if any(w in a for w in ("run", "sprint", "chase")): return "run"
    if any(w in a for w in ("walk", "approach", "enter", "leave", "follow")): return "walk"
    if any(w in a for w in ("wave", "greet")): return "wave"
    if any(w in a for w in ("point", "signal", "warn")): return "point"
    if any(w in a for w in ("jump", "celebrate", "cheer")): return "jump"
    if any(w in a for w in ("sit", "wait")): return "sit"
    if any(w in a for w in ("talk", "speak", "say", "explain")): return "talk"
    return "idle"


def _draw_character(draw, x, ground, scale, pose, expression, t, color):
    h = 255 * scale
    phase = t * (13 if pose == "run" else 7)
    bob = abs(math.sin(phase)) * (18 if pose == "run" else 9) if pose in ("run", "walk", "jump") else math.sin(t*3)*3
    if pose == "jump": bob = abs(math.sin(t*4))*95
    gy = ground - bob
    head_r = 34 * scale
    head = (x, gy - h + head_r)
    neck = (x, gy - h + 2*head_r)
    hip = (x, gy - h*.40)
    lw = max(5, int(9*scale))
    draw.ellipse((head[0]-head_r, head[1]-head_r, head[0]+head_r, head[1]+head_r),
                 fill="#FFFFFF", outline=color, width=lw)
    eye_y = head[1]-5*scale
    eye_dx = 12*scale
    draw.ellipse((x-eye_dx-3, eye_y-3, x-eye_dx+3, eye_y+3), fill=color)
    draw.ellipse((x+eye_dx-3, eye_y-3, x+eye_dx+3, eye_y+3), fill=color)
    if expression == "happy":
        draw.arc((x-15*scale, head[1]+3, x+15*scale, head[1]+23*scale), 0, 180, fill=color, width=3)
    elif expression == "sad":
        draw.arc((x-15*scale, head[1]+13, x+15*scale, head[1]+31*scale), 180, 360, fill=color, width=3)
    elif pose == "talk":
        mouth = 5 + abs(math.sin(t*12))*8
        draw.ellipse((x-5*scale, head[1]+10, x+5*scale, head[1]+10+mouth), fill=color)
    else:
        draw.line((x-9*scale, head[1]+15, x+9*scale, head[1]+15), fill=color, width=3)
    draw.line((neck, hip), fill=color, width=lw)
    shoulder_y = neck[1]+22*scale
    shoulder_l, shoulder_r = (x-25*scale, shoulder_y), (x+25*scale, shoulder_y)
    stride = math.sin(phase) * (42 if pose == "run" else 25) * scale if pose in ("run","walk") else 0
    if pose == "wave":
        left_elbow, left_hand = (x-50*scale, shoulder_y+42*scale), (x-65*scale, shoulder_y+78*scale)
        right_elbow, right_hand = (x+48*scale, shoulder_y-42*scale), (x+65*scale+math.sin(t*12)*12, shoulder_y-105*scale)
    elif pose == "point":
        left_elbow, left_hand = (x-55*scale, shoulder_y+35*scale), (x-70*scale, shoulder_y+78*scale)
        right_elbow, right_hand = (x+62*scale, shoulder_y-12*scale), (x+125*scale, shoulder_y-30*scale)
    elif pose in ("run","walk","jump"):
        left_elbow, left_hand = (x-40*scale, shoulder_y+stride*.45), (x-55*scale, shoulder_y+stride)
        right_elbow, right_hand = (x+40*scale, shoulder_y-stride*.45), (x+55*scale, shoulder_y-stride)
    else:
        left_elbow, left_hand = (x-45*scale, shoulder_y+45*scale), (x-35*scale, shoulder_y+95*scale)
        right_elbow, right_hand = (x+45*scale, shoulder_y+45*scale), (x+35*scale, shoulder_y+95*scale)
    for a,b,c in ((shoulder_l,left_elbow,left_hand),(shoulder_r,right_elbow,right_hand)):
        draw.line((a,b,c), fill=color, width=lw, joint="curve")
    hip_l, hip_r = (x-16*scale, hip[1]), (x+16*scale, hip[1])
    if pose == "sit":
        legs = ((hip_l,(x-65*scale,hip[1]+38*scale),(x-105*scale,hip[1]+38*scale)),
                (hip_r,(x+65*scale,hip[1]+38*scale),(x+105*scale,hip[1]+38*scale)))
    else:
        legs = ((hip_l,(x-28*scale+stride,hip[1]+62*scale),(x-35*scale+stride,ground)),
                (hip_r,(x+28*scale-stride,hip[1]+62*scale),(x+35*scale-stride,ground)))
    for a,b,c in legs:
        draw.line((a,b,c), fill=color, width=lw, joint="curve")
        draw.line((c[0]-13*scale,c[1],c[0]+13*scale,c[1]), fill=color, width=lw)


def _draw_speech_bubble(draw, center_x: float, top_y: float, text: str):
    """Draw readable dialogue text in a bubble above its speaking character."""
    spoken = " ".join(str(text).split())
    if not spoken:
        return
    font = _font(25)
    lines = textwrap.wrap(spoken, width=34, break_long_words=True, break_on_hyphens=True) or [spoken]
    line_height = 34
    padding_x, padding_y = 22, 16
    bubble_width = min(WIDTH - 48, max(210, max(draw.textbbox((0, 0), line, font=font)[2] for line in lines) + padding_x * 2))
    bubble_height = len(lines) * line_height + padding_y * 2
    left = max(24, min(WIDTH - bubble_width - 24, center_x - bubble_width / 2))
    top = max(150, min(HEIGHT - bubble_height - 220, top_y - bubble_height - 28))
    right, bottom = left + bubble_width, top + bubble_height
    draw.rounded_rectangle((left, top, right, bottom), radius=24, fill="#FFFFFF", outline="#172554", width=4)
    pointer_x = max(left + 34, min(right - 34, center_x))
    draw.polygon([(pointer_x - 13, bottom - 2), (pointer_x + 13, bottom - 2),
                  (center_x, bottom + 24)], fill="#FFFFFF")
    draw.line((pointer_x - 13, bottom - 2, center_x, bottom + 24), fill="#172554", width=3)
    draw.line((pointer_x + 13, bottom - 2, center_x, bottom + 24), fill="#172554", width=3)
    for index, line in enumerate(lines):
        draw.text((left + padding_x, top + padding_y + index * line_height),
                  line, font=font, fill="#0F172A")


def _scene_frame(scene, time_s: float):
    image = Image.new("RGB", (WIDTH, HEIGHT), "#F3F5F7")
    draw = ImageDraw.Draw(image)
    _background(draw, str(scene.get("environment", "plain")), time_s)
    # Ground-level story props are simple illustrative shapes, not static full-scene plates.
    for idx, prop in enumerate(scene.get("background_props", [])[:4]):
        x = 80 + idx*150
        draw.rounded_rectangle((x, HEIGHT*.63, x+90, HEIGHT*.70), radius=10, fill="#94A3B8")
    tracks = scene.get("character_tracks", [])
    actor_positions = {}
    for idx, track in enumerate(tracks[:4]):
        frames = track.get("keyframes") or [{"x": .5, "y": .76, "pose": "idle"}]
        current = max((f for f in frames if float(f.get("t",0)) <= time_s/max(.001,float(scene.get("duration_seconds",1)))), key=lambda f: float(f.get("t",0)), default=frames[0])
        x = max(.15, min(.85, float(current.get("x", .5)))) * WIDTH
        ground = max(.58, min(.88, float(current.get("y", .76)))) * HEIGHT
        pose = _pose(str(current.get("action", track.get("action",""))), time_s)
        if str(current.get("pose","")) in {"walk","run","wave","point","jump","sit"}: pose = str(current["pose"])
        # Drive mouth movement from measured speaker intervals in the audio timeline.
        scene_duration = max(0.001, float(scene.get("duration_seconds", 1)))
        scene_progress = max(0.0, min(1.0, time_s / scene_duration))
        speaking = any(
            float(interval.get("start", 0)) <= scene_progress <= float(interval.get("end", 0))
            for interval in (track.get("speaking_intervals") or [])
        )
        if speaking:
            pose = "talk"
        expr = str(track.get("expression","neutral")).casefold()
        scale = 1.12 if idx == 0 else .98
        color = "#172554" if idx == 0 else "#9F1239" if idx == 1 else "#166534"
        _draw_character(draw, x, ground, scale, pose, expr, time_s, color)
        actor_positions[str(track.get("character_id", ""))] = (x, ground - 255 * scale)
    scene_duration = max(0.001, float(scene.get("duration_seconds", 1)))
    scene_progress = max(0.0, min(1.0, time_s / scene_duration))
    for line in scene.get("dialogue_lines", []) or []:
        start = float(line.get("start", 0))
        end = float(line.get("end", 0))
        speaker = str(line.get("speaker_id", ""))
        if start <= scene_progress <= end and speaker in actor_positions:
            actor_x, head_top = actor_positions[speaker]
            _draw_speech_bubble(draw, actor_x, head_top, str(line.get("text", "")))
            break
    beat = str(scene.get("story_action", "")).strip()
    if beat:
        label = beat[:72]
        draw.rounded_rectangle((34, 55, WIDTH-34, 135), radius=20, fill="#FFFFFF", outline="#CBD5E1", width=3)
        draw.text((55, 78), label, font=_font(24), fill="#0F172A")
    return image


def render_stickmen_video(job_id: str) -> Path:
    """Render the approved Mythveil animation plan in the approved Stickmen visual style."""
    from pipeline.approvals import require_approval
    from pipeline.state import job_dir, load_job, set_stage, fail_job, save_job
    from pipeline.production import read_script, _build_cinematic_audio_mix
    from pipeline.niche_config import resolve_target_duration, MAX_SHORTS_DURATION_SECONDS
    from pipeline.subtitle_engine import write_word_subtitles, write_srt_subtitles

    require_approval(job_id, "idea")
    folder = job_dir(job_id)
    job = load_job(job_id)
    script = read_script(job_id)
    plan_path = folder / "script" / "animation_2d.json"
    if not plan_path.is_file():
        from pipeline.animation_2d import build_animation_plan
        build_animation_plan(job_id)
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    scenes = plan.get("scenes", [])
    if not scenes:
        raise ValueError("Stickmen renderer requires a non-empty approved scene plan.")
    audio = folder / "audio" / "narration.wav"
    timeline = folder / "audio" / "audio_timeline.json"
    if not audio.is_file() or not timeline.is_file():
        raise FileNotFoundError("Narration and measured word timeline are required.")
    ffmpeg = os.environ.get("MYTHVEIL_FFMPEG", "ffmpeg")
    ffprobe = os.environ.get("MYTHVEIL_FFPROBE", "ffprobe")
    probe = subprocess.run([ffprobe,"-v","error","-show_entries","format=duration",
        "-of","default=noprint_wrappers=1:nokey=1",str(audio)],capture_output=True,text=True,check=True,timeout=60)
    duration = float(probe.stdout.strip())
    target = resolve_target_duration(job)
    minimum = float(job.get("min_duration_seconds", max(55,target-15)))
    maximum = min(float(job.get("max_duration_seconds",target)), float(MAX_SHORTS_DURATION_SECONDS))
    if not minimum <= duration <= maximum:
        raise ValueError(f"Stickmen narration duration {duration:.2f}s is outside saved job contract {minimum:.0f}-{maximum:.0f}s.")
    render_dir = folder / "render" / "stickmen"
    render_dir.mkdir(parents=True, exist_ok=True)
    final_dir = folder / "final"
    final_dir.mkdir(parents=True, exist_ok=True)
    safe_title = re.sub(r"[^A-Za-z0-9_-]+","_",script.get("title","Mythveil")).strip("_")[:70] or "Mythveil"
    output = final_dir / (safe_title + ".mp4")
    telegram = final_dir / (safe_title + "_telegram.mp4")
    for stale in (output, telegram):
        if stale.exists() or stale.is_symlink():
            if stale.is_symlink(): raise PermissionError("Refusing to overwrite a symbolic-link video artifact.")
            stale.unlink()
    set_stage(job_id,"render","running","Stickmen-style characters and environments are being animated in portrait scenes.")
    try:
        clips = []
        total_plan = sum(max(.1,float(s.get("duration_seconds",0))) for s in scenes)
        cursor = 0.0
        for index, scene in enumerate(scenes,1):
            seconds = max(.1,float(scene.get("duration_seconds",0)))
            clip = render_dir / f"scene_{index:02d}.mp4"
            command = [ffmpeg,"-y","-hide_banner","-loglevel","error","-f","rawvideo",
                "-pix_fmt","rgb24","-s",f"{WIDTH}x{HEIGHT}","-r",str(FPS),"-i","-",
                "-an","-c:v","libx264","-preset","veryfast","-crf","21","-pix_fmt","yuv420p",
                "-movflags","+faststart",str(clip)]
            proc = subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
            frames = max(1,round(seconds*FPS))
            try:
                for frame in range(frames):
                    frame_time = frame/FPS
                    proc.stdin.write(_scene_frame(scene,frame_time).tobytes())
                proc.stdin.close()
                err = proc.stderr.read().decode("utf-8","replace")
                code = proc.wait(timeout=max(120,frames//8))
                if code: raise RuntimeError(f"FFmpeg scene {index} failed: {err[-1200:]}")
            except Exception:
                if proc.poll() is None: proc.kill()
                raise
            if not clip.is_file() or clip.stat().st_size < 1024:
                raise RuntimeError(f"Stickmen scene {index} did not produce a valid MP4.")
            clips.append(clip)
            cursor += seconds
        concat = render_dir / "concat.txt"
        concat.write_text("\n".join("file '" + p.resolve().as_posix().replace("'", "'\\''") + "'" for p in clips) + "\n", encoding="utf-8")
        mixed_audio, _mix = _build_cinematic_audio_mix(job_id,script,audio,duration,
            [float(s.get("duration_seconds",0)) for s in scenes],render_dir,ffmpeg)
        ass = folder / "audio" / "narration_words.ass"
        srt = folder / "audio" / "narration_words.srt"
        write_word_subtitles(timeline,ass,expected_text=script.get("narration"),audio_duration=duration)
        write_srt_subtitles(timeline,srt,expected_text=script.get("narration"),audio_duration=duration)
        # FFmpeg subtitle filter path escaping is required for Android/Termux paths.
        ass_filter_path = str(ass.resolve()).replace("\\","/").replace(":","\\:").replace("'","\\'")
        subprocess.run([ffmpeg,"-y","-hide_banner","-loglevel","error","-f","concat","-safe","0",
            "-i",str(concat),"-i",str(mixed_audio),"-vf",f"ass='{ass_filter_path}'",
            "-map","0:v:0","-map","1:a:0","-c:v","libx264","-preset","veryfast","-crf","20",
            "-pix_fmt","yuv420p","-r",str(FPS),"-c:a","aac","-b:a","192k","-t",f"{duration:.3f}",
            "-movflags","+faststart",str(output)],check=True,timeout=3600,
            stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        verify = subprocess.run([ffprobe,"-v","error","-show_entries",
            "stream=codec_type,codec_name,width,height,r_frame_rate,duration","-show_entries",
            "format=duration","-of","json",str(output)],capture_output=True,text=True,check=True,timeout=60)
        meta = json.loads(verify.stdout)
        video = next((x for x in meta.get("streams",[]) if x.get("codec_type")=="video"),None)
        sound = next((x for x in meta.get("streams",[]) if x.get("codec_type")=="audio"),None)
        actual = float(meta.get("format",{}).get("duration",0) or 0)
        if (not video or video.get("width")!=WIDTH or video.get("height")!=HEIGHT
            or video.get("r_frame_rate")!=f"{FPS}/1" or not sound
            or sound.get("codec_name")!="aac" or abs(actual-duration)>.8):
            raise RuntimeError("Stickmen master failed portrait H.264/AAC/24fps/duration validation.")
        bitrate = max(350000,min(3500000,int((46000000*8/duration)-128000)))
        subprocess.run([ffmpeg,"-y","-hide_banner","-loglevel","error","-i",str(output),
            "-map","0:v:0","-map","0:a:0","-c:v","libx264","-preset","veryfast",
            "-b:v",str(bitrate),"-maxrate",str(int(bitrate*1.1)),"-bufsize",str(bitrate*2),
            "-pix_fmt","yuv420p","-r",str(FPS),"-c:a","aac","-b:a","96k","-ac","2",
            "-movflags","+faststart",str(telegram)],check=True,timeout=1800,
            stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        if not telegram.is_file() or telegram.stat().st_size>48000000:
            raise RuntimeError("Stickmen Telegram export failed size validation.")
        job = load_job(job_id)
        job.setdefault("outputs",{}).update({
            "video":str(output),"telegram_video":str(telegram),"subtitles":str(ass),
            "subtitle_sidecar":str(srt),"subtitles_burned_in":True,
            "renderer":"stickmen_style_native","animation_style":"animated_stickman_story_scenes",
            "video_resolution":f"{WIDTH}x{HEIGHT}","frame_rate":FPS,
            "telegram_video_bytes":telegram.stat().st_size,
        })
        save_job(job)
        set_stage(job_id,"render","complete","Portrait stickman scenes, narration, word-synced subtitles and delivery MP4s passed media validation.")
        return output
    except Exception as exc:
        fail_job(job_id,"render",f"{type(exc).__name__}: {exc}")
        raise
