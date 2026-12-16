import subprocess
from pathlib import Path
from pipeline.stickmen_renderer import _scene_frame, WIDTH, HEIGHT, FPS

out = Path("artifacts/stickmen_adapter_smoke.mp4")
out.parent.mkdir(parents=True, exist_ok=True)
scene = {
    "duration_seconds": 6.0,
    "environment": "classroom",
    "story_action": "A student finds the answer",
    "background_props": ["desk", "books"],
    "character_tracks": [
        {"expression":"happy","action":"walk then wave",
         "keyframes":[
             {"t":0.0,"x":0.22,"y":0.76,"pose":"walk","action":"walk"},
             {"t":0.45,"x":0.50,"y":0.76,"pose":"wave","action":"wave"},
             {"t":0.80,"x":0.72,"y":0.76,"pose":"point","action":"point"},
             {"t":1.0,"x":0.72,"y":0.76,"pose":"talk","action":"talk"}]},
        {"expression":"surprised","action":"react",
         "keyframes":[
             {"t":0.0,"x":0.78,"y":0.76,"pose":"idle","action":"idle"},
             {"t":0.55,"x":0.78,"y":0.76,"pose":"jump","action":"jump"}]}
    ]
}
cmd=["ffmpeg","-y","-hide_banner","-loglevel","error","-f","rawvideo","-pix_fmt","rgb24",
     "-s",f"{WIDTH}x{HEIGHT}","-r",str(FPS),"-i","-","-an","-c:v","libx264",
     "-preset","veryfast","-crf","20","-pix_fmt","yuv420p","-movflags","+faststart",str(out)]
p=subprocess.Popen(cmd,stdin=subprocess.PIPE,stderr=subprocess.PIPE)
for i in range(6*FPS):
    p.stdin.write(_scene_frame(scene,i/FPS).tobytes())
p.stdin.close()
err=p.stderr.read().decode("utf-8","replace")
if p.wait()!=0: raise RuntimeError(err)
print(f"created {out} {out.stat().st_size} bytes, {WIDTH}x{HEIGHT} at {FPS}fps")
