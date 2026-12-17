"""Cf scene-plate renderer; An production is dispatched to Stickmen."""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil
import subprocess
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

from pipeline.approvals import require_approval
from pipeline.animation_2d import build_animation_plan, sample_keyframes
from production_modes import CF, AN
from pipeline.production import _build_cinematic_audio_mix, read_script
from pipeline.subtitle_engine import word_events_from_timeline, write_word_subtitles, write_srt_subtitles
from pipeline.state import job_dir, load_job, save_job, set_stage, fail_job

LOGICAL_WIDTH, LOGICAL_HEIGHT = 720, 1280
WIDTH, HEIGHT, FPS = 1080, 1920, 24
OUTPUT_WIDTH, OUTPUT_HEIGHT = WIDTH, HEIGHT
RENDER_SCALE = WIDTH / LOGICAL_WIDTH


class _ScaledDraw:
    """Rasterize logical scene geometry directly on the native 1080p canvas."""
    def __init__(self, draw):
        self._draw = draw

    @staticmethod
    def _coords(values):
        return tuple(int(round(value * RENDER_SCALE)) for value in values)

    @classmethod
    def _points(cls, points):
        return [cls._coords(point) for point in points]

    def line(self, xy, *args, **kwargs):
        xy = self._points(xy) if xy and isinstance(xy[0], (tuple, list)) else self._coords(xy)
        if "width" in kwargs:
            kwargs["width"] = max(1, int(round(kwargs["width"] * RENDER_SCALE)))
        return self._draw.line(xy, *args, **kwargs)

    def polygon(self, xy, *args, **kwargs):
        return self._draw.polygon(self._points(xy), *args, **kwargs)

    def ellipse(self, xy, *args, **kwargs):
        return self._draw.ellipse(self._coords(xy), *args, **kwargs)

    def rectangle(self, xy, *args, **kwargs):
        if "width" in kwargs:
            kwargs["width"] = max(1, int(round(kwargs["width"] * RENDER_SCALE)))
        return self._draw.rectangle(self._coords(xy), *args, **kwargs)

    def rounded_rectangle(self, xy, *args, **kwargs):
        for key in ("radius", "width"):
            if key in kwargs:
                kwargs[key] = max(1, int(round(kwargs[key] * RENDER_SCALE)))
        return self._draw.rounded_rectangle(self._coords(xy), *args, **kwargs)

    def arc(self, xy, *args, **kwargs):
        if "width" in kwargs:
            kwargs["width"] = max(1, int(round(kwargs["width"] * RENDER_SCALE)))
        return self._draw.arc(self._coords(xy), *args, **kwargs)

    def pieslice(self, xy, *args, **kwargs):
        if "width" in kwargs:
            kwargs["width"] = max(1, int(round(kwargs["width"] * RENDER_SCALE)))
        return self._draw.pieslice(self._coords(xy), *args, **kwargs)

    def text(self, xy, *args, **kwargs):
        xy = self._coords(xy)
        if "stroke_width" in kwargs:
            kwargs["stroke_width"] = max(1, int(round(kwargs["stroke_width"] * RENDER_SCALE)))
        return self._draw.text(xy, *args, **kwargs)


def _scaled_draw(image, mode="RGBA"):
    return _ScaledDraw(ImageDraw.Draw(image, mode))


def _to_output_frame(frame):
    """Require the native 1080p canvas; never upscale a lower-resolution frame."""
    if frame.size != (OUTPUT_WIDTH, OUTPUT_HEIGHT):
        raise ValueError(
            f"Renderer must draw natively at {OUTPUT_WIDTH}x{OUTPUT_HEIGHT}; got {frame.size}."
        )
    return frame


def _shade(color, factor):
    return tuple(max(0, min(255, int(channel * factor))) for channel in color)


def _palette(character_id, design):
    digest = hashlib.sha256((character_id + design).encode("utf-8")).digest()
    words = str(design).casefold()
    skin_map = {
        "turquoise": (102,174,153), "teal skin": (102,174,153),
        "violet": (150,133,190), "purple skin": (150,133,190),
        "amber skin": (194,151,105), "bronze skin": (194,151,105),
        "blue skin": (104,151,194), "rose skin": (174,126,145),
        "pink skin": (174,126,145), "green skin": (164,173,112),
        "silver skin": (170,180,190), "pale skin": (205,184,163),
    }
    coat_map = {
        "navy": (42,61,83), "burgundy": (93,53,68),
        "crimson": (110,45,55), "moss-green": (48,96,66),
        "moss green": (48,96,66), "emerald": (36,91,68),
        "violet": (89,70,112), "purple": (89,70,112),
        "brown": (119,77,47), "leather": (119,77,47),
        "teal": (48,83,99), "black": (37,39,49),
        "white": (188,190,190), "red": (118,49,55),
    }
    accent_map = {
        "brass": (224,177,89), "gold": (224,177,89),
        "copper": (208,119,110), "silver": (165,190,232),
        "teal trim": (116,194,196), "ivory": (215,204,177),
        "jade": (130,190,157), "amber": (210,158,72),
    }
    skin = next((color for word, color in skin_map.items() if word in words),
                [(91,184,169), (158,132,207), (210,157,104), (103,158,218), (198,125,154), (155,181,105), (215,178,112), (125,169,164), (184,145,205), (111,190,205)][digest[0] % 10])
    coat = next((color for word, color in coat_map.items() if word in words),
                [(35,57,91), (112,48,65), (48,91,68), (92,62,126), (132,78,43), (35,102,112), (83,86,103), (118,74,91), (52,87,111), (105,94,55)][digest[1] % 10])
    accent = next((color for word, color in accent_map.items() if word in words),
                  [(242,190,82), (101,211,207), (233,126,111), (205,205,231), (190,220,126), (224,151,82), (154,191,236), (223,164,192)][digest[2] % 8])
    return skin, coat, accent

def _draw_species_features(draw, cx, cy, p, design, skin, coat, accent,
                          facing="front", expression="neutral", speaking=False):
    """Add compact species cues to the same humanoid model in every body view."""
    words = str(design).casefold()
    if facing == "back":
        if any(term in words for term in ("bull", "bovine", "ox")):
            for direction in (-1, 1):
                draw.polygon([
                    (cx + direction*p(20), cy-p(28)),
                    (cx + direction*p(42), cy-p(66)),
                    (cx + direction*p(48), cy-p(18))
                ], fill=(*accent,255))
        if any(term in words for term in ("snake", "serpent", "cobra")):
            draw.arc((cx-p(58),cy-p(65),cx+p(58),cy+p(75)),
                     190,350,fill=(*accent,230),width=max(2,p(9)))
        return

    if any(term in words for term in ("bull", "bovine", "ox")):
        # Give Bull a broad animal muzzle and visible bovine profile, not a
        # human mouth with decorative horns.
        if facing in ("profile_left", "profile_right"):
            direction = -1 if facing == "profile_left" else 1
            muzzle = [(cx+direction*p(8),cy+p(10)),
                      (cx+direction*p(36),cy+p(14)),
                      (cx+direction*p(55),cy+p(30)),
                      (cx+direction*p(42),cy+p(49)),
                      (cx+direction*p(10),cy+p(44))]
            draw.polygon(muzzle,fill=(*_shade(skin,0.78),255),
                         outline=(*_shade(skin,0.48),255))
            draw.ellipse((cx+direction*p(39)-p(4),cy+p(25),
                          cx+direction*p(39)+p(4),cy+p(32)),
                         fill=(43,31,31,255))
            draw.line((cx+direction*p(17),cy+p(49),
                       cx+direction*p(43),cy+p(47)),
                      fill=(58,31,36,255),width=max(2,p(3)))
            draw.polygon([(cx-direction*p(17),cy-p(26)),
                          (cx-direction*p(35),cy-p(62)),
                          (cx-direction*p(25),cy-p(18))],
                         fill=(*accent,255))
            draw.polygon([(cx-direction*p(21),cy-p(7)),
                          (cx-direction*p(52),cy-p(20)),
                          (cx-direction*p(38),cy+p(9))],
                         fill=(*skin,255),outline=(*_shade(skin,0.55),255))
        else:
            draw.polygon([(cx-p(27),cy+p(5)),(cx-p(43),cy+p(19)),
                          (cx-p(40),cy+p(47)),(cx-p(22),cy+p(61)),
                          (cx+p(22),cy+p(61)),(cx+p(40),cy+p(47)),
                          (cx+p(43),cy+p(19)),(cx+p(27),cy+p(5))],
                         fill=(*_shade(skin,0.78),255),
                         outline=(*_shade(skin,0.48),255))
            for direction in (-1,1):
                draw.ellipse((cx+direction*p(17)-p(5),cy+p(29),
                              cx+direction*p(17)+p(5),cy+p(40)),
                             fill=(43,31,31,255))
                draw.ellipse((cx+direction*p(48)-p(10),cy-p(4),
                              cx+direction*p(48)+p(10),cy+p(15)),
                             fill=(*skin,255),outline=(*_shade(skin,0.55),255),
                             width=max(2,p(2)))
                draw.line([(cx+direction*p(25),cy-p(31)),
                           (cx+direction*p(43),cy-p(67)),
                           (cx+direction*p(55),cy-p(75))],
                          fill=(*accent,255),width=max(4,p(9)))
            if speaking:
                draw.ellipse((cx-p(12),cy+p(45),cx+p(12),cy+p(60)),
                             fill=(48,23,28,255))
            elif expression in ("happy","amused","smiling"):
                draw.arc((cx-p(15),cy+p(40),cx+p(15),cy+p(60)),
                         5,175,fill=(58,30,35,255),width=max(2,p(3)))
            elif expression in ("sad","worried","afraid"):
                draw.arc((cx-p(15),cy+p(48),cx+p(15),cy+p(66)),
                         185,355,fill=(58,30,35,255),width=max(2,p(3)))
            elif expression in ("angry","furious","suspicious"):
                draw.line((cx-p(14),cy+p(54),cx+p(14),cy+p(50)),
                          fill=(58,30,35,255),width=max(2,p(3)))
            else:
                draw.line((cx-p(13),cy+p(52),cx+p(13),cy+p(52)),
                          fill=(58,30,35,255),width=max(2,p(3)))
        if expression in ("angry","furious","suspicious"):
            draw.line((cx-p(31),cy-p(4),cx-p(10),cy-p(12)),
                      fill=(38,28,31,255),width=max(3,p(5)))
            draw.line((cx+p(10),cy-p(12),cx+p(31),cy-p(4)),
                      fill=(38,28,31,255),width=max(3,p(5)))
        elif expression in ("afraid","surprised","shocked"):
            draw.ellipse((cx-p(31),cy-p(18),cx-p(9),cy+p(5)),
                         outline=(38,28,31,255),width=max(2,p(3)))
            draw.ellipse((cx+p(9),cy-p(18),cx+p(31),cy+p(5)),
                         outline=(38,28,31,255),width=max(2,p(3)))

    if any(term in words for term in ("snake", "serpent", "cobra")):
        # A restrained hood outline, scale marks and slit pupils distinguish the serpent.
        draw.arc((cx-p(57),cy-p(66),cx+p(57),cy+p(70)),
                 185,355,fill=(*accent,245),width=max(2,p(10)))
        for row in range(3):
            yy=cy+p(49+row*10)
            for direction in (-1,1):
                xx=cx+direction*p(18+row*5)
                draw.arc((xx-p(5),yy-p(4),xx+p(5),yy+p(4)),
                         0,180,fill=(*_shade(skin,0.62),220),width=max(1,p(2)))
        for direction in (-1,1):
            xx=cx+direction*p(22)
            draw.rounded_rectangle((xx-p(2),cy-p(4),xx+p(2),cy+p(8)),
                                   radius=max(1,p(2)),fill=(28,30,36,255))

    if "lion" in words:
        mane = _shade(coat,0.72)
        draw.arc((cx-p(59),cy-p(66),cx+p(59),cy+p(75)),
                 185,355,fill=(*mane,255),width=max(2,p(15)))
        for direction in (-1,1):
            for row in range(3):
                yy=cy-p(32)+row*p(19)
                xx=cx+direction*p(47)
                draw.line((xx,yy,xx+direction*p(10),yy+p(12)),
                          fill=(*accent,230),width=max(1,p(3)))

    if "mouse" in words or "rodent" in words:
        for direction in (-1,1):
            ex=cx+direction*p(39)
            draw.ellipse((ex-p(19),cy-p(65),ex+p(19),cy-p(27)),
                         fill=(*coat,255),outline=(*_shade(coat,0.55),255),
                         width=max(1,p(3)))
            draw.ellipse((ex-p(10),cy-p(56),ex+p(10),cy-p(36)),
                         fill=(190,116,125,235))
            draw.line((cx+direction*p(17),cy+p(29),
                       cx+direction*p(47),cy+p(25)),
                      fill=(*_shade(skin,0.65),220),width=max(1,p(2)))


def _draw_nepali_cultural_details(draw, scene, phase):
    """Add restrained Himalayan/Nepali Hindu landmarks only when context fits."""
    setting = str(scene.get("environment", scene.get("setting", ""))).casefold()
    mood = str(scene.get("mood", "")).casefold()
    action = str(scene.get("story_action", scene.get("action", ""))).casefold()
    props = " ".join(str(x) for x in (
        scene.get("background_props", scene.get("props", [])) or []
    )).casefold()
    words = " ".join((setting, mood, action, props))
    mountain = any(x in words for x in (
        "himalaya", "himalayan", "mountain", "high-altitude", "nepal", "valley"
    ))
    temple = any(x in words for x in (
        "temple", "mandir", "shrine", "pagoda", "courtyard", "patan",
        "bhaktapur", "kathmandu", "nepali heritage"
    ))
    shiva = any(x in words for x in ("shiva", "lingam", "trishul", "trident shrine"))

    if mountain:
        # Distant snow peaks stay low-contrast behind the action.
        draw.polygon([(0,610),(90,390),(165,535),(260,315),(365,550),
                      (470,350),(585,555),(720,365),(720,660)],
                     fill=(102,119,132,105))
        draw.polygon([(210,405),(260,315),(306,420),(275,397),(260,374),
                      (245,397)],fill=(218,220,211,185))
        draw.polygon([(420,438),(470,350),(516,443),(487,420),(470,398),
                      (452,421)],fill=(224,224,213,175))
        draw.polygon([(670,430),(720,365),(720,485)],fill=(222,222,212,150))

    if temple:
        # Small tiered pagoda silhouette, carved struts and brass bells.
        draw.rectangle((285,500,435,760),fill=(83,62,51,220),
                       outline=(171,139,96,235),width=5)
        for y, half in ((500,125),(445,105),(395,82)):
            draw.polygon([(360-half,y+32),(360,y),(360+half,y+32),
                          (360+half-14,y+48),(360,y+24),(360-half+14,y+48)],
                         fill=(111,63,48,235),outline=(197,157,104,245))
            draw.line((360-half+18,y+43,360,y+18,360+half-18,y+43),
                      fill=(221,184,126,220),width=3)
        for x in (310,410):
            draw.line((x,535,x,730),fill=(194,151,99,220),width=5)
            for y in (565,625,685):
                draw.line((x-12,y,x+12,y+10),fill=(218,179,122,200),width=3)
        draw.arc((335,470,385,530),0,180,fill=(226,190,121,230),width=4)
        draw.ellipse((352,510,368,526),fill=(226,190,121,220))
        # Two small temple pennants, not a full-screen religious banner.
        draw.polygon([(360,390),(360,345),(402,360),(360,374)],
                     fill=(153,49,45,225))

    if temple or shiva:
        # A modest stone shrine and a small brass trident remain background details.
        draw.rectangle((515,805,640,840),fill=(83,82,79,235))
        draw.polygon([(530,805),(625,805),(610,735),(545,735)],
                     fill=(123,124,120,220),outline=(173,164,145,220))
        if shiva:
            draw.ellipse((566,752,590,795),fill=(76,78,80,245))
            draw.ellipse((560,780,596,799),fill=(68,70,72,245))
            draw.line((615,780,615,700),fill=(188,151,87,240),width=5)
            draw.line((595,716,615,700,635,716),fill=(188,151,87,240),width=4)
            draw.line((605,710,605,694),fill=(188,151,87,240),width=3)
        else:
            draw.ellipse((568,755,588,800),fill=(120,122,121,230))
        # Tiny carved-stone lines keep the shrine from dominating the scene.
        for y in (815,825):
            draw.line((530,y,625,y),fill=(192,176,149,110),width=2)

    if any(x in words for x in ("dhunge dhara", "stone spout", "water spout")):
        draw.polygon([(85,800),(125,755),(165,800)],fill=(112,111,104,235))
        draw.rectangle((92,800,158,870),fill=(101,103,99,235))
        draw.ellipse((112,810,138,840),fill=(38,81,104,230))
        water_y=842+int(5*math.sin(phase*math.tau*2))
        draw.line((125,840,125,water_y+65),fill=(105,178,198,210),width=4)
        draw.ellipse((92,905,158,918),fill=(70,125,142,115))


def _limb(draw, points, fill, width):
    draw.line(points, fill=fill, width=width, joint="curve")
    radius = max(5, width // 2)
    for x, y in points:
        draw.ellipse((x-radius, y-radius, x+radius, y+radius), fill=fill)


def _reach_side(sample):
    """Choose the leading hand from explicit action direction, then body facing."""
    action = str(sample.get("action", "")).casefold()
    if re.search(r"\b(left|leftward|to the left)\b", action):
        return -1
    if re.search(r"\b(right|rightward|to the right)\b", action):
        return 1
    angle = float(sample.get("facing_angle", 0.0))
    if angle < -1.0:
        return -1
    if angle > 1.0:
        return 1
    return 1 if float(sample.get("x", 0.5)) < 0.5 else -1


def _draw_character_front(canvas, character, sample, frame_number, frame_count, index, total):
    """Draw a complete, clothed fictional humanoid actor with readable anatomy."""
    draw = ImageDraw.Draw(canvas, "RGBA")
    skin, coat, accent = _palette(character["character_id"], character["design"])
    x = int(float(sample["x"]) * WIDTH)
    ground = int(float(sample["y"]) * HEIGHT)
    scale = float(sample.get("scale", 1.0)) * (0.90 if total >= 3 else 1.0 if total == 2 else 1.08)
    h = int(470 * scale * RENDER_SCALE)
    unit = h / 470.0
    def p(v):
        return int(v * unit)
    phase = frame_number / max(1, frame_count - 1) * math.tau * 2
    pose = str(sample.get("pose", "neutral"))
    design = str(character.get("design", "")).casefold()
    moving = pose in ("walk", "run")
    stride = math.sin(phase) * (p(34) if pose == "run" else p(25)) if moving else 0
    bob = abs(math.sin(phase)) * p(8) if moving else 0
    crouch_drop = p(62) if pose == "crouch" else p(28) if pose == "sit" else 0
    top = ground - h + int(bob) + crouch_drop

    # Soft contact shadow keeps feet grounded in the illustrated environment.
    shadow_w = p(150)
    draw.ellipse((x-shadow_w//2, ground-p(12), x+shadow_w//2, ground+p(12)),
                 fill=(12, 17, 27, 105))

    # Establish shared body anchors before drawing any optional silhouette details.
    hip_y = top + p(328)

    # Story-specific silhouette details are drawn behind the body.
    if any(word in design for word in ("cape", "cloak")):
        draw.polygon([(x-p(48),top+p(170)),(x-p(100),top+p(245)),
                      (x-p(70),ground-p(18)),(x+p(75),ground-p(18)),
                      (x+p(100),top+p(245)),(x+p(48),top+p(170))],
                     fill=(*coat,225))
        draw.line((x-p(70),ground-p(25),x+p(70),ground-p(25)),
                  fill=(*accent,210),width=p(5))
    if "wing" in design:
        draw.polygon([(x-p(48),top+p(170)),(x-p(150),top+p(205)),
                      (x-p(175),top+p(310)),(x-p(78),top+p(270))],
                     fill=(*accent,220),outline=(*coat,255))
        draw.polygon([(x+p(48),top+p(170)),(x+p(150),top+p(205)),
                      (x+p(175),top+p(310)),(x+p(78),top+p(270))],
                     fill=(*accent,220),outline=(*coat,255))
    if "tail" in design:
        draw.arc((x-p(100),hip_y-p(20),x+p(150),ground+p(20)),
                 180,330,fill=(*coat,255),width=p(18))

    # Body silhouette: layered coat/tunic, not line-only limbs.
    head_cx, head_cy = x, top + p(72)
    head_w, head_h = p(92), p(106)
    torso_top = top + p(142)
    hip_y = top + p(328)

    # Legs and boots, with articulated joints.
    leg_fill = (42, 48, 65, 255)
    left_hip, right_hip = (x-p(24), hip_y), (x+p(24), hip_y)
    left_knee = (x-p(34)-int(stride), top+p(392))
    right_knee = (x+p(34)+int(stride), top+p(392))
    left_lift = max(0.0, math.sin(phase)) * p(20) if moving else 0
    right_lift = max(0.0, -math.sin(phase)) * p(20) if moving else 0
    left_ankle, right_ankle = (x-p(43)-int(stride), ground-p(38)-int(left_lift)), (x+p(43)+int(stride), ground-p(38)-int(right_lift))
    _limb(draw, [left_hip, left_knee, left_ankle], leg_fill, p(34))
    _limb(draw, [right_hip, right_knee, right_ankle], leg_fill, p(34))
    boot = (35, 37, 49, 255)
    draw.rounded_rectangle((left_ankle[0]-p(31), left_ankle[1]-p(10), left_ankle[0]+p(22), left_ankle[1]+p(30)),
                           radius=p(12), fill=boot)
    draw.rounded_rectangle((right_ankle[0]-p(22), right_ankle[1]-p(10), right_ankle[0]+p(31), right_ankle[1]+p(30)),
                           radius=p(12), fill=boot)
    draw.line((left_ankle[0]-p(20), left_ankle[1]+p(21), left_ankle[0]+p(12), left_ankle[1]+p(21)),
              fill=(*accent, 230), width=max(2,p(4)))
    draw.line((right_ankle[0]-p(12), right_ankle[1]+p(21), right_ankle[0]+p(20), right_ankle[1]+p(21)),
              fill=(*accent, 230), width=max(2,p(4)))

    # Torso with shoulders, waist, collar, belt and decorative seams.
    coat_shadow = _shade(coat, 0.62)
    coat_highlight = _shade(coat, 1.30)
    torso = [
        (x-p(47), torso_top+p(15)), (x-p(72), torso_top+p(52)),
        (x-p(60), hip_y-p(5)), (x+p(60), hip_y-p(5)),
        (x+p(72), torso_top+p(52)), (x+p(47), torso_top+p(15))
    ]
    draw.polygon(torso, fill=(*coat, 255))
    draw.polygon([(x-p(47), torso_top+p(18)), (x-p(29), torso_top+p(31)),
                  (x-p(36), hip_y-p(13)), (x-p(52), hip_y-p(13))],
                 fill=(*coat_shadow, 225))
    draw.polygon([(x+p(35), torso_top+p(28)), (x+p(48), torso_top+p(19)),
                  (x+p(53), hip_y-p(15)), (x+p(39), hip_y-p(15))],
                 fill=(*coat_highlight, 180))
    draw.polygon([(x-p(48), torso_top+p(20)), (x, torso_top+p(62)),
                  (x+p(48), torso_top+p(20)), (x+p(30), torso_top+p(120)),
                  (x, torso_top+p(145)), (x-p(30), torso_top+p(120))],
                 fill=(*accent, 210))
    draw.rounded_rectangle((x-p(58), hip_y-p(40), x+p(58), hip_y-p(18)),
                           radius=p(8), fill=(35, 38, 50, 255))
    if any(word in design for word in ("armor", "armour", "breastplate")):
        draw.polygon([(x-p(44),torso_top+p(22)),(x,torso_top+p(5)),
                      (x+p(44),torso_top+p(22)),(x+p(36),hip_y-p(55)),
                      (x,hip_y-p(38)),(x-p(36),hip_y-p(55))],
                     fill=(*accent,235),outline=(*coat,255))
        draw.ellipse((x-p(68),torso_top+p(28),x-p(32),torso_top+p(75)),
                     fill=(*accent,255),outline=(*coat,255),width=p(4))
        draw.ellipse((x+p(32),torso_top+p(28),x+p(68),torso_top+p(75)),
                     fill=(*accent,255),outline=(*coat,255),width=p(4))
    draw.ellipse((x-p(8), hip_y-p(39), x+p(8), hip_y-p(22)), fill=(*accent,255))
    draw.rounded_rectangle((x-p(31), hip_y-p(32), x+p(31), hip_y-p(25)),
                           radius=p(3), fill=(*accent,255))
    draw.rounded_rectangle((x-p(24), torso_top+p(78), x-p(5), torso_top+p(112)),
                           radius=p(4), fill=(*coat_shadow,255),
                           outline=(*accent,210), width=max(1,p(2)))
    draw.line((x-p(19), torso_top+p(88), x-p(9), torso_top+p(88)),
              fill=(*coat_highlight,220), width=max(1,p(2)))
    for yy in (torso_top+p(75), torso_top+p(105)):
        draw.ellipse((x-p(5), yy-p(5), x+p(5), yy+p(5)), fill=(*accent,255))

    # Arms have sleeves, elbows and hands. Reach/point poses extend the leading arm.
    arm_sleeve = (*coat, 255)
    swing = int(math.sin(phase) * p(25)) if moving else 0
    reach = pose in ("reach", "point", "interact")
    left_shoulder = (x-p(48), torso_top+p(36))
    right_shoulder = (x+p(48), torso_top+p(36))
    left_elbow = (x-p(83)-swing, torso_top+p(105))
    right_elbow = (x+p(83)+swing, torso_top+p(105))
    left_hand = (x-p(74)-swing, torso_top+p(170))
    right_hand = (x+p(74)+swing, torso_top+p(170))
    if reach:
        if _reach_side(sample) > 0:
            right_elbow, right_hand = (x+p(105), torso_top+p(22)), (x+p(145), torso_top+p(2))
        else:
            left_elbow, left_hand = (x-p(105), torso_top+p(22)), (x-p(145), torso_top+p(2))
    if pose == "celebrate":
        left_elbow, left_hand = (x-p(85), torso_top-p(25)), (x-p(112), torso_top-p(82))
        right_elbow, right_hand = (x+p(85), torso_top-p(25)), (x+p(112), torso_top-p(82))
    elif pose == "recoil":
        left_elbow, left_hand = (x-p(100), torso_top+p(15)), (x-p(145), torso_top-p(35))
        right_elbow, right_hand = (x+p(100), torso_top+p(15)), (x+p(145), torso_top-p(35))
    elif pose == "crouch":
        left_elbow, left_hand = (x-p(78), torso_top+p(105)), (x-p(112), hip_y-p(5))
        right_elbow, right_hand = (x+p(78), torso_top+p(105)), (x+p(112), hip_y-p(5))
    _limb(draw, [left_shoulder, left_elbow, left_hand], arm_sleeve, p(28))
    _limb(draw, [right_shoulder, right_elbow, right_hand], arm_sleeve, p(28))
    for hx, hy in (left_hand, right_hand):
        draw.ellipse((hx-p(13), hy-p(13), hx+p(13), hy+p(13)), fill=(*skin,255))

    # Head, ears, neck and expressive face.
    draw.rounded_rectangle((x-p(18), torso_top-p(8), x+p(18), torso_top+p(35)),
                           radius=p(10), fill=(*skin,255))
    draw.ellipse((head_cx-head_w//2, head_cy-head_h//2,
                  head_cx+head_w//2, head_cy+head_h//2), fill=(*skin,255),
                 outline=(35,31,42,255), width=max(2,p(5)))
    draw.ellipse((head_cx-head_w//2-p(9), head_cy-p(10),
                  head_cx-head_w//2+p(11), head_cy+p(18)), fill=(*skin,255))
    draw.ellipse((head_cx+head_w//2-p(11), head_cy-p(10),
                  head_cx+head_w//2+p(9), head_cy+p(18)), fill=(*skin,255))
    # Hair/hood silhouette and a signature crest make each design distinct.
    design = character["design"].casefold()
    if any(word in design for word in ("hood", "cloak", "masked")):
        draw.pieslice((head_cx-head_w//2-p(8), head_cy-head_h//2-p(12),
                       head_cx+head_w//2+p(8), head_cy+head_h//2+p(8)),
                      180, 360, fill=(*coat,255))
    else:
        hair = (35, 34, 49, 255)
        draw.pieslice((head_cx-head_w//2-p(5), head_cy-head_h//2-p(9),
                       head_cx+head_w//2+p(5), head_cy+p(32)),
                      180, 355, fill=hair)
        if "horn" in design or "antler" in design:
            draw.polygon([(x-p(28),head_cy-p(35)),(x-p(45),head_cy-p(78)),
                          (x-p(8),head_cy-p(50)),(x+p(10),head_cy-p(52)),
                          (x+p(43),head_cy-p(82)),(x+p(27),head_cy-p(30))],
                         fill=(*accent,255))
    if any(word in design for word in ("crest", "swept silver", "feathered")):
        draw.polygon([(x-p(18),head_cy-p(42)),(x+p(4),head_cy-p(105)),
                      (x+p(24),head_cy-p(38)),(x+p(6),head_cy-p(55))],
                     fill=(*accent,255))
    if "braid" in design:
        draw.line((x+p(38),head_cy+p(20),x+p(64),head_cy+p(92),
                   x+p(46),head_cy+p(145)),fill=(*coat,255),width=p(18))
        draw.ellipse((x+p(38),head_cy+p(132),x+p(54),head_cy+p(148)),
                     fill=(*accent,255))
    eye_y = head_cy + p(4)
    eye_dx = p(22)
    eye_color = (245, 238, 220, 255)
    draw.ellipse((x-eye_dx-p(8), eye_y-p(7), x-eye_dx+p(8), eye_y+p(7)), fill=eye_color)
    draw.ellipse((x+eye_dx-p(8), eye_y-p(7), x+eye_dx+p(8), eye_y+p(7)), fill=eye_color)
    draw.ellipse((x-eye_dx-p(3), eye_y-p(4), x-eye_dx+p(4), eye_y+p(5)), fill=(28,30,43,255))
    draw.ellipse((x+eye_dx-p(3), eye_y-p(4), x+eye_dx+p(4), eye_y+p(5)), fill=(28,30,43,255))
    for eye_x in (x-eye_dx, x+eye_dx):
        draw.ellipse((eye_x-p(1), eye_y-p(3), eye_x+p(2), eye_y-p(1)),
                     fill=(255,255,255,235))
    draw.line((x, head_cy+p(12), x+p(3), head_cy+p(24)),
              fill=(*_shade(skin,0.72),190), width=max(1,p(2)))
    expression = str(character.get("expression", "neutral")).casefold()
    brow_y = eye_y-p(15)
    if expression in ("afraid", "surprised", "concerned"):
        draw.line((x-eye_dx-p(9),brow_y-p(4),x-eye_dx+p(7),brow_y-p(8)), fill=(40,30,42,255), width=p(5))
        draw.line((x+eye_dx-p(7),brow_y-p(8),x+eye_dx+p(9),brow_y-p(4)), fill=(40,30,42,255), width=p(5))
    else:
        draw.line((x-eye_dx-p(9),brow_y,x-eye_dx+p(8),brow_y-p(2)), fill=(40,30,42,255), width=p(5))
        draw.line((x+eye_dx-p(8),brow_y-p(2),x+eye_dx+p(9),brow_y), fill=(40,30,42,255), width=p(5))
    if "glasses" in design or "spectacles" in design:
        draw.ellipse((x-eye_dx-p(13),eye_y-p(13),x-eye_dx+p(13),eye_y+p(13)),
                     outline=(*accent,255),width=max(2,p(4)))
        draw.ellipse((x+eye_dx-p(13),eye_y-p(13),x+eye_dx+p(13),eye_y+p(13)),
                     outline=(*accent,255),width=max(2,p(4)))
        draw.line((x-eye_dx+p(12),eye_y,x+eye_dx-p(12),eye_y),
                  fill=(*accent,255),width=max(2,p(4)))
    if "mask" in design:
        draw.polygon([(x-p(36),eye_y+p(16)),(x+p(36),eye_y+p(16)),
                      (x+p(22),eye_y+p(50)),(x,eye_y+p(58)),
                      (x-p(22),eye_y+p(50))],fill=(*coat,255))
    mouth_y = head_cy+p(38)
    if bool(sample.get("speaking", pose == "speak")):
        # Lip movement is driven only by the measured character-audio interval.
        mouth_open = 5 + int((1 + math.sin(phase * 5.0)) * p(7))
        draw.ellipse((x-p(10),mouth_y-p(3),x+p(10),mouth_y+mouth_open),
                     fill=(67,32,47,255))
    else:
        # All characters keep their mouths closed outside their own dialogue.
        draw.line((x-p(10),mouth_y,x+p(10),mouth_y),
                  fill=(67,32,47,255), width=max(2,p(4)))
    # Scarf and shoulder details.
    draw.arc((x-p(50),torso_top+p(4),x+p(50),torso_top+p(90)),
             5,175,fill=(*accent,255),width=max(3,p(8)))
    draw.line((x+p(30),torso_top+p(20),x+p(48),torso_top+p(110)),
              fill=(*accent,220),width=max(2,p(5)))
    _draw_species_features(
        draw, head_cx, head_cy, p, design, skin, coat, accent,
        sample.get("facing", "front"),
        character.get("expression", "neutral"), bool(sample.get("speaking", False))
    )


def _is_speaking_at(scene_time, intervals):
    """Use half-open measured intervals so lips stop on the exact end boundary."""
    return any(
        float(interval["start"]) <= scene_time < float(interval["end"])
        for interval in intervals
    )


def _draw_character(canvas, character, sample, frame_number, frame_count, index, total):
    """Draw a coordinated full-body view for each yaw, including limbs and feet."""
    facing = str(sample.get("facing", "front")).casefold()
    if facing == "front":
        _draw_character_front(canvas, character, sample, frame_number, frame_count, index, total)
        return

    # Start from the identity-consistent actor, then repaint every anatomical
    # region in the selected view. No front-facing limbs are left underneath.
    layer = Image.new("RGBA", (WIDTH, HEIGHT), (0, 0, 0, 0))
    _draw_character_front(layer, character, sample, frame_number, frame_count, index, total)
    center = int(float(sample["x"]) * WIDTH)
    ground = int(float(sample["y"]) * HEIGHT)
    left, right = max(0, center - int(205 * RENDER_SCALE)), min(WIDTH, center + int(205 * RENDER_SCALE))
    top, bottom = max(0, ground - int(510 * RENDER_SCALE)), min(HEIGHT, ground + int(35 * RENDER_SCALE))
    # Rebuild turned actors on a clean layer. Reusing the front-view pixels
    # here caused front-facing eyes, limbs and clothing seams to bleed through.
    actor = Image.new("RGBA", (right - left, bottom - top), (0, 0, 0, 0))
    skin, coat, accent = _palette(character["character_id"], character["design"])
    actor_scale = float(sample.get("scale", 1.0)) * (0.90 if total >= 3 else 1.0 if total == 2 else 1.08)
    cx = center - left
    cy = ground - int(398 * actor_scale * RENDER_SCALE) - top
    p = lambda value: int(value * actor_scale * RENDER_SCALE)
    pose = str(sample.get("pose", "neutral")).casefold()
    phase = frame_number / max(1, frame_count - 1) * math.tau * 2
    moving = pose in ("walk", "run")
    stride = int(math.sin(phase) * p(34 if pose == "run" else 22)) if moving else 0
    if moving:
        cy += int(abs(math.sin(phase)) * p(5))
    elif pose == "crouch":
        cy += p(38)
    elif pose == "sit":
        cy += p(22)
    torso_top, hip_y = cy + p(70), cy + p(256)
    foot_y = ground - top - p(38)
    d = ImageDraw.Draw(actor, "RGBA")
    design_words = str(character.get("design", "")).casefold()
    # Keep signature silhouette accessories visible after the clean redraw.
    if any(word in design_words for word in ("cape", "cloak")):
        d.polygon([(cx-p(42),torso_top+p(12)),(cx-p(92),torso_top+p(75)),
                   (cx-p(65),foot_y),(cx+p(65),foot_y),
                   (cx+p(92),torso_top+p(75)),(cx+p(42),torso_top+p(12))],
                  fill=(*coat,225))
    if "wing" in design_words:
        d.polygon([(cx-p(38),torso_top+p(18)),(cx-p(132),torso_top+p(42)),
                   (cx-p(158),hip_y+p(40)),(cx-p(62),hip_y+p(12))],
                  fill=(*accent,220),outline=(*coat,255))
        d.polygon([(cx+p(38),torso_top+p(18)),(cx+p(132),torso_top+p(42)),
                   (cx+p(158),hip_y+p(40)),(cx+p(62),hip_y+p(12))],
                  fill=(*accent,220),outline=(*coat,255))
    leg_fill = (42, 48, 65, 255)
    boot = (35, 37, 49, 255)
    outline = (35, 31, 42, 255)

    if facing == "back":
        # Rear silhouette: back of head, shoulders, coat, both arms, both legs.
        d.ellipse((cx-p(48),cy-p(55),cx+p(48),cy+p(55)), fill=(*skin,255), outline=outline, width=max(2,p(4)))
        d.pieslice((cx-p(52),cy-p(62),cx+p(52),cy+p(50)),180,360,fill=(*coat,255))
        rear_design = str(character.get("design", "")).casefold()
        # Rear-view identity details remain visible when the face is turned away.
        if "horn" in rear_design or "antler" in rear_design:
            d.polygon([
                (cx-p(30),cy-p(35)),(cx-p(48),cy-p(82)),
                (cx-p(12),cy-p(55)),(cx+p(10),cy-p(55)),
                (cx+p(46),cy-p(84)),(cx+p(28),cy-p(32))
            ], fill=(*accent,255), outline=outline)
        if any(word in rear_design for word in ("crest", "swept silver", "feathered")):
            d.polygon([
                (cx-p(18),cy-p(43)),(cx+p(4),cy-p(105)),
                (cx+p(24),cy-p(38)),(cx+p(6),cy-p(55))
            ], fill=(*accent,255))
        if "braid" in rear_design:
            d.line(
                (cx+p(35),cy+p(22),cx+p(58),cy+p(70),cx+p(44),cy+p(118)),
                fill=(*coat,255),width=max(5,p(17))
            )
            d.ellipse((cx+p(36),cy+p(105),cx+p(52),cy+p(121)),fill=(*accent,255))
        # A visible rear hair seam differentiates the back of the head from the face.
        d.arc((cx-p(31),cy-p(30),cx+p(31),cy+p(48)),5,175,
              fill=(*accent,245),width=max(2,p(5)))
        d.polygon([(cx-p(56),torso_top+p(10)),(cx-p(70),torso_top+p(45)),
                   (cx-p(52),hip_y),(cx+p(52),hip_y),
                   (cx+p(70),torso_top+p(45)),(cx+p(56),torso_top+p(10))],
                  fill=(*coat,255))
        d.polygon([(cx-p(45),torso_top+p(18)),(cx,torso_top+p(42)),
                   (cx+p(45),torso_top+p(18)),(cx+p(34),hip_y-p(12)),
                   (cx,hip_y-p(2)),(cx-p(34),hip_y-p(12))],
                  fill=(*accent,190))
        d.line((cx,torso_top+p(42),cx,hip_y-p(18)),fill=(*accent,245),width=max(2,p(5)))
        d.line((cx-p(42),hip_y-p(25),cx+p(42),hip_y-p(25)),fill=boot,width=max(5,p(12)))
        for direction in (-1,1):
            shoulder=(cx+direction*p(48),torso_top+p(32))
            elbow=(cx+direction*p(76),torso_top+p(105))
            hand=(cx+direction*p(68),torso_top+p(160))
            if pose == "reach" and direction == _reach_side(sample):
                elbow=(cx+direction*p(92),torso_top+p(16))
                hand=(cx+direction*p(132),torso_top-p(18))
            elif pose == "celebrate":
                elbow=(cx+direction*p(82),torso_top-p(24))
                hand=(cx+direction*p(112),torso_top-p(82))
            elif pose == "recoil":
                elbow=(cx+direction*p(96),torso_top+p(12))
                hand=(cx+direction*p(142),torso_top-p(38))
            elif pose == "crouch":
                elbow=(cx+direction*p(78),torso_top+p(112))
                hand=(cx+direction*p(106),hip_y-p(4))
            _limb(d,[shoulder,elbow,hand],(*coat,255),max(6,p(27)))
            d.ellipse((hand[0]-p(12),hand[1]-p(12),hand[0]+p(12),hand[1]+p(12)),fill=(*skin,255))
            hip=(cx+direction*p(22),hip_y-p(2))
            knee=(cx+direction*p(30)-direction*stride,hip_y+p(65))
            ankle=(cx+direction*p(27)-direction*stride,foot_y)
            _limb(d,[hip,knee,ankle],leg_fill,max(7,p(31)))
            d.rounded_rectangle((ankle[0]-p(20),foot_y-p(10),ankle[0]+p(20),foot_y+p(8)),
                                radius=max(2,p(6)),fill=boot)

    elif facing in ("profile_left","profile_right"):
        direction=-1 if facing=="profile_left" else 1
        # Side silhouette: one dominant shoulder/arm, staggered legs and side-on feet.
        d.ellipse((cx-p(34),cy-p(48),cx+p(34),cy+p(48)),fill=(*skin,255),outline=outline,width=max(2,p(4)))
        nose_x=cx+direction*p(30)
        d.polygon([(nose_x-direction*p(8),cy-p(5)),(nose_x+direction*p(13),cy+p(5)),
                   (nose_x-direction*p(8),cy+p(14))],fill=(*skin,255))
        d.ellipse((cx+direction*p(9)-p(4),cy-p(12),cx+direction*p(9)+p(4),cy-p(3)),
                  fill=(245,238,220,255))
        d.ellipse((cx+direction*p(10)-p(2),cy-p(11),cx+direction*p(10)+p(2),cy-p(4)),
                  fill=(28,30,43,255))
        d.polygon([(cx-direction*p(36),torso_top+p(8)),
                   (cx-direction*p(18),torso_top-p(2)),
                   (cx+direction*p(42),torso_top+p(12)),
                   (cx+direction*p(54),torso_top+p(70)),
                   (cx+direction*p(44),hip_y-p(18)),
                   (cx+direction*p(22),hip_y+p(2)),
                   (cx-direction*p(38),hip_y-p(4))],
                  fill=(*coat,255), outline=outline)
        d.polygon([(cx-direction*p(22),torso_top+p(28)),
                   (cx+direction*p(34),torso_top+p(34)),
                   (cx+direction*p(39),hip_y-p(34)),
                   (cx-direction*p(25),hip_y-p(26))],
                  fill=(*_shade(coat,0.72),220))
        d.line((cx+direction*p(3),torso_top+p(35),cx+direction*p(12),hip_y-p(20)),
               fill=(*accent,235),width=max(3,p(7)))
        shoulder=(cx+direction*p(14),torso_top+p(32))
        elbow=(cx+direction*p(42),torso_top+p(100))
        hand=(cx+direction*p(48),torso_top+p(158))
        if pose == "reach":
            elbow=(cx+direction*p(64),torso_top+p(18))
            hand=(cx+direction*p(112),torso_top-p(10))
        elif pose == "point":
            elbow=(cx+direction*p(60),torso_top+p(35))
            hand=(cx+direction*p(126),torso_top+p(18))
        elif pose == "celebrate":
            elbow=(cx+direction*p(62),torso_top-p(26))
            hand=(cx+direction*p(88),torso_top-p(86))
        elif pose == "recoil":
            elbow=(cx+direction*p(68),torso_top+p(12))
            hand=(cx+direction*p(110),torso_top-p(42))
        elif pose == "crouch":
            elbow=(cx+direction*p(52),torso_top+p(112))
            hand=(cx+direction*p(72),hip_y-p(4))
        _limb(d,[shoulder,elbow,hand],(*coat,255),max(6,p(25)))
        d.ellipse((hand[0]-p(12),hand[1]-p(12),hand[0]+p(12),hand[1]+p(12)),fill=(*skin,255))
        mouth_x=cx+direction*p(28)
        mouth_y=cy+p(28)
        if bool(sample.get("speaking", pose == "speak")):
            d.ellipse((mouth_x-p(7),mouth_y-p(3),mouth_x+p(7),mouth_y+p(9)),
                      fill=(67,32,47,255))
        else:
            d.line((mouth_x-p(7),mouth_y,mouth_x+p(7),mouth_y),
                   fill=(67,32,47,255),width=max(2,p(3)))
        for offset in (-1,1):
            lift=max(0.0,math.sin(phase+offset*math.pi))*p(20) if moving else 0
            hip=(cx+direction*p(offset*9),hip_y-p(2))
            knee=(cx+direction*p(offset*15)+offset*stride,hip_y+p(65)-int(lift*0.45))
            ankle=(cx+direction*p(offset*18)+offset*stride,foot_y-int(lift))
            _limb(d,[hip,knee,ankle],leg_fill,max(7,p(27)))
            toe=ankle[0]+direction*p(24)
            d.rounded_rectangle((min(ankle[0],toe),ankle[1]-p(9),max(ankle[0],toe),ankle[1]+p(8)),
                                radius=max(2,p(5)),fill=boot)

    elif facing in ("three_quarter_left","three_quarter_right"):
        direction=-1 if facing=="three_quarter_left" else 1
        # Three-quarter view narrows and offsets the torso, hips, paired limbs and face.
        d.ellipse((cx-direction*p(14)-p(42),cy-p(52),cx-direction*p(14)+p(42),cy+p(52)),
                  fill=(*skin,255),outline=outline,width=max(2,p(4)))
        far_eye=cx-direction*p(28)
        near_eye=cx+direction*p(9)
        d.ellipse((far_eye-p(5),cy-p(10),far_eye+p(5),cy+p(2)),fill=(245,238,220,255))
        d.ellipse((near_eye-p(6),cy-p(12),near_eye+p(6),cy+p(3)),fill=(245,238,220,255))
        d.polygon([(cx+direction*p(27),cy-p(5)),(cx+direction*p(46),cy+p(6)),
                   (cx+direction*p(22),cy+p(15))],fill=(*skin,255))
        d.polygon([(cx-direction*p(45),torso_top+p(12)),(cx+direction*p(37),torso_top+p(18)),
                   (cx+direction*p(49),hip_y-p(8)),(cx-direction*p(30),hip_y)],
                  fill=(*coat,255))
        d.polygon([(cx-direction*p(28),torso_top+p(22)),(cx+direction*p(25),torso_top+p(30)),
                   (cx+direction*p(30),hip_y-p(24)),(cx-direction*p(20),hip_y-p(20))],
                  fill=(*accent,205))
        mouth_x=cx+direction*p(31)
        mouth_y=cy+p(29)
        if bool(sample.get("speaking", pose == "speak")):
            d.ellipse((mouth_x-p(7),mouth_y-p(3),mouth_x+p(7),mouth_y+p(9)),
                      fill=(67,32,47,255))
        else:
            d.line((mouth_x-p(7),mouth_y,mouth_x+p(7),mouth_y),
                   fill=(67,32,47,255),width=max(2,p(3)))
        for side,depth in ((-1,0.72),(1,1.0)):
            shoulder=(cx+direction*p(side*34),torso_top+p(35))
            elbow=(cx+direction*p(side*52),torso_top+p(100+depth*8))
            hand=(cx+direction*p(side*44),torso_top+p(158+depth*4))
            if pose == "reach" and side == _reach_side(sample):
                elbow=(cx+direction*p(side*62),torso_top+p(18))
                hand=(cx+direction*p(side*104),torso_top-p(12))
            elif pose == "celebrate":
                elbow=(cx+direction*p(side*58),torso_top-p(25))
                hand=(cx+direction*p(side*88),torso_top-p(82))
            elif pose == "recoil":
                elbow=(cx+direction*p(side*64),torso_top+p(10))
                hand=(cx+direction*p(side*105),torso_top-p(38))
            elif pose == "crouch":
                elbow=(cx+direction*p(side*48),torso_top+p(112))
                hand=(cx+direction*p(side*70),hip_y-p(5))
            _limb(d,[shoulder,elbow,hand],(*coat,255),max(6,p(24*depth)))
            d.ellipse((hand[0]-p(11),hand[1]-p(11),hand[0]+p(11),hand[1]+p(11)),fill=(*skin,255))
            lift=max(0.0,math.sin(phase+side*math.pi))*p(18) if moving else 0
            hip=(cx+direction*p(side*19),hip_y-p(2))
            knee=(cx+direction*p(side*31)-side*stride,hip_y+p(65)-int(lift*0.45))
            ankle=(cx+direction*p(side*25)-side*stride,foot_y-int(lift))
            _limb(d,[hip,knee,ankle],leg_fill,max(7,p(29*depth)))
            toe=ankle[0]+direction*p(18)
            d.rounded_rectangle((min(ankle[0],toe),ankle[1]-p(9),max(ankle[0],toe),ankle[1]+p(8)),
                                radius=max(2,p(5)),fill=boot)

    else:
        raise ValueError("Unsupported character facing: " + facing)

    _draw_species_features(
        d, cx, cy, p, design_words, skin, coat, accent, facing,
        character.get("expression", "neutral"), bool(sample.get("speaking", False))
    )
    # Preserve character-specific tail details in a consistent position behind the turned body.
    if "tail" in str(character.get("design","")).casefold():
        d.arc((cx-p(75),hip_y-p(15),cx+p(95),foot_y+p(5)),180,330,
              fill=(*coat,255),width=max(3,p(15)))
    # The whole actor is yaw-projected only after every body part has been redrawn.
    angle=abs(float(sample.get("facing_angle",90.0)))
    factor=0.18+0.82*abs(math.cos(math.radians(angle)))
    new_width=max(1,int(actor.width*factor))
    actor=actor.resize((new_width,actor.height),Image.Resampling.LANCZOS)
    canvas.paste(actor,(center-new_width//2,top),actor)

def _timeline_state(timeline, scene_time):
    """Resolve the active timed action and normalized progress for one frame."""
    for item in timeline or []:
        start, end = float(item["start"]), float(item["end"])
        if start <= scene_time < end or (scene_time >= 1.0 and end == 1.0):
            progress = max(0.0, min(1.0, (scene_time - start) / max(0.001, end - start)))
            return str(item.get("action", "")), progress
    return "", 0.0


def _prop_state(scene, keywords, scene_time):
    motion = scene.get("motion_timeline") or {}
    for prop in motion.get("props", []):
        name = str(prop.get("name", "")).casefold()
        if any(word in name for word in keywords):
            return _timeline_state(prop.get("timeline", []), scene_time)
    return "", 0.0



def _draw_environment_atmosphere(draw, phase, words):
    """Draw deterministic, story-requested weather, fire, smoke and water motion."""
    words = str(words).casefold()
    def has(*terms):
        return any(term in words for term in terms)

    if has("storm", "lightning", "thunder"):
        pulse = max(0.0, 1.0 - abs((phase % 1.0) - 0.23) * 18.0)
        if pulse > 0.0:
            draw.rectangle((0, 0, LOGICAL_WIDTH, LOGICAL_HEIGHT),
                           fill=(205, 218, 235, int(34 * pulse)))
            if pulse > 0.55:
                bolt_x = 145 + int(phase * 113) % 420
                draw.line(
                    [(bolt_x, 0), (bolt_x-28, 170), (bolt_x+8, 210),
                     (bolt_x-45, 365), (bolt_x+12, 315), (bolt_x+28, 500)],
                    fill=(225, 235, 248, int(220 * pulse)), width=7
                )

    if has("rain", "downpour", "shower"):
        for i in range(42):
            x = (i * 47 + int(phase * 310)) % LOGICAL_WIDTH
            y = (i * 83 + int(phase * 510)) % LOGICAL_HEIGHT
            length = 14 + (i % 4) * 5
            draw.line((x, y, x-7, y+length),
                      fill=(145, 184, 215, 145), width=2)

    if has("snow", "snowfall", "blizzard"):
        for i in range(38):
            drift = int(16 * math.sin(phase * math.tau + i * 0.8))
            x = (i * 61 + drift + int(phase * 24)) % LOGICAL_WIDTH
            y = (i * 97 + int(phase * 145)) % LOGICAL_HEIGHT
            radius = 2 + (i % 3)
            draw.ellipse((x-radius, y-radius, x+radius, y+radius),
                         fill=(235, 241, 247, 190))

    if has("fog", "mist", "haze"):
        for i in range(5):
            y = 440 + i * 142
            drift = int(35 * math.sin(phase * math.tau + i * 0.9))
            alpha = 22 + (i % 2) * 9
            draw.ellipse((drift-180, y-28, drift+420, y+38),
                         fill=(190, 204, 211, alpha))
            draw.ellipse((drift+250, y-18, drift+850, y+42),
                         fill=(190, 204, 211, alpha))

    if has("dust", "sandstorm", "sand storm", "ash"):
        for i in range(34):
            x = (i * 53 + int(phase * 125)) % LOGICAL_WIDTH
            y = (i * 89 + int(phase * 31)) % LOGICAL_HEIGHT
            radius = 2 + (i % 4)
            draw.ellipse((x-radius, y-radius, x+radius, y+radius),
                         fill=(190, 166, 126, 70 + (i % 3) * 18))

    if has("ember", "embers", "spark", "sparks"):
        for i in range(24):
            rise = int((phase * (80 + i % 5 * 13) + i * 29) % 230)
            x = (i * 59 + int(13 * math.sin(phase * math.tau + i))) % LOGICAL_WIDTH
            y = 980 - rise
            radius = 2 + (i % 3)
            draw.ellipse((x-radius, y-radius, x+radius, y+radius),
                         fill=(255, 156 + (i % 3) * 20, 75, 150))

    if has("fire", "flame", "bonfire", "fireplace", "torch"):
        for i, base_x in enumerate((185, 540)):
            flicker = int(12 * math.sin(phase * math.tau * 3.0 + i * 1.7))
            base_y = 1000 + (i % 2) * 22
            width = 24 + (i % 2) * 8
            draw.ellipse((base_x-52, base_y-22, base_x+52, base_y+12),
                         fill=(255, 120, 42, 42))
            draw.polygon(
                [(base_x-width, base_y), (base_x-width//2+flicker, base_y-55),
                 (base_x+flicker, base_y-118-(i % 2)*12),
                 (base_x+width+flicker, base_y-48), (base_x+width, base_y)],
                fill=(235, 91, 35, 225)
            )
            draw.polygon(
                [(base_x-width//2, base_y), (base_x+flicker//2, base_y-72),
                 (base_x+width//2, base_y)],
                fill=(255, 196, 91, 230)
            )
            for puff in range(4):
                smoke_y = base_y - 125 - puff * 42 - int(phase * 25) % 24
                smoke_x = base_x + int(13 * math.sin(phase * math.tau + puff))
                radius = 13 + puff * 5
                draw.ellipse((smoke_x-radius, smoke_y-radius,
                              smoke_x+radius, smoke_y+radius),
                             fill=(115, 119, 126, max(8, 42-puff*8)))

    if has("river", "stream", "lake", "pond", "ocean", "sea", "waterfall", "water"):
        for row in range(7):
            y = 895 + row * 48
            offset = int(22 * math.sin(phase * math.tau * 1.5 + row * 0.7))
            for col in range(3):
                x = col * 245 - 40 + offset
                width = 74 + (row % 3) * 15
                draw.arc((x, y, x+width, y+18), 185, 350,
                         fill=(130, 190, 211, 120), width=3)
        if has("waterfall"):
            for i in range(12):
                x = 560 + (i % 4) * 18
                y = 620 + (i * 47 + int(phase * 260)) % 570
                draw.line((x, y, x+2, y+28),
                          fill=(170, 211, 224, 125), width=3)

def _draw_illustrated_atmosphere(frame, scene, phase):
    """Animate only explicitly requested atmospheric elements over AI scene plates."""
    motion = scene.get("motion_timeline") or {}
    environment_action, _progress = _timeline_state(
        motion.get("environment", []), phase
    )
    parts = [
        scene.get("setting", ""),
        scene.get("mood", ""),
        scene.get("story_action", ""),
        environment_action,
        *scene.get("background_props", []),
    ]
    words = " ".join(str(part) for part in parts)
    # Fire and water are already painted into the AI plate. Do not draw
    # duplicate procedural flames or waves over their illustrated locations.
    words = re.sub(
        r"\b(fire|flame|bonfire|fireplace|torch|river|stream|lake|pond|ocean|sea|waterfall|water)\b",
        " ", words, flags=re.IGNORECASE
    )
    _draw_environment_atmosphere(_scaled_draw(frame), phase, words)
    return frame


def _blend_scene_transition(previous, current, frame_index, transition_frames):
    """Crossfade the first frames of a new scene from the previous scene's last frame."""
    if previous is None or transition_frames < 1 or frame_index >= transition_frames:
        return current
    alpha = (frame_index + 1) / float(transition_frames)
    return Image.blend(previous, current, max(0.0, min(1.0, alpha)))


def _procedural_environment(scene, frame_number, frame_count):
    """Draw a complete story environment and its props with Pillow only."""
    setting = str(scene.get("environment", "")).casefold()
    mood = str(scene.get("mood", "")).casefold()
    props = " ".join(str(x) for x in scene.get("background_props", [])).casefold()
    action = str(scene.get("story_action", "")).casefold()
    if any(x in setting for x in ("forest", "wood", "grove", "tree")):
        sky, far, near, ground = (18,31,45), (35,63,62), (24,48,46), (37,48,42)
    elif any(x in setting for x in ("cave", "tunnel", "underground", "mine")):
        sky, far, near, ground = (17,22,34), (42,48,60), (29,34,46), (38,39,46)
    elif any(x in setting for x in ("room", "house", "hall", "corridor", "castle", "temple")):
        sky, far, near, ground = (27,29,45), (65,61,67), (43,42,54), (47,43,49)
    elif any(x in setting for x in ("city", "street", "village", "market")):
        sky, far, near, ground = (24,36,58), (49,62,80), (37,47,64), (45,46,53)
    else:
        sky, far, near, ground = (21,32,55), (48,65,82), (34,48,68), (43,49,59)
    image = Image.new("RGB", (WIDTH, HEIGHT))
    raw_draw = ImageDraw.Draw(image, "RGBA")
    for y in range(HEIGHT):
        t = y / HEIGHT
        c = tuple(int(sky[i]*(1-t*0.55)+ground[i]*(t*0.55)) for i in range(3))
        raw_draw.line((0,y,WIDTH,y), fill=(*c,255))
    d = _ScaledDraw(raw_draw)
    phase = frame_number / max(1, frame_count-1)
    motion = scene.get("motion_timeline") or {}
    environment_action, _environment_progress = _timeline_state(
        motion.get("environment", []), phase
    )
    environment_words = (
        environment_action + " " + action + " " + setting + " " + mood + " " + props
    ).casefold()
    wind = 7 * math.sin(phase * math.tau) if any(
        word in environment_words for word in ("wind", "sway", "gust", "storm")
    ) else 0.0
    glow = int(18 + 8 * math.sin(phase * math.tau))
    d.ellipse((510,105,625,220), fill=(220,204,160,210))
    for i in range(7):
        x = (i*131 + int(phase*80)) % WIDTH
        y = 150 + (i*79) % 360
        d.ellipse((x,y,x+4,y+4), fill=(235,224,190,150))
    d.polygon([(0,700),(115,520),(235,690),(360,490),(505,690),(635,535),
               (720,670),(720,920),(0,920)], fill=(*far,255))
    # Trees, distant buildings and architectural silhouettes.
    for i in range(7):
        sway = int(wind * math.sin(phase * math.tau + i * 0.7))
        x = i*118-20 + sway
        if "forest" in setting or "wood" in setting or "tree" in setting:
            d.rectangle((x+40,560,x+58,940), fill=(45,39,39,255))
            d.ellipse((x-5,470,x+110,690), fill=(*near,255))
        elif any(k in setting for k in ("city","village","street")):
            h = 180 + (i%3)*85
            d.rectangle((x+15,760-h,x+102,780), fill=(*near,255))
            for wy in range(790-h,760,42):
                d.rectangle((x+30,wy,x+43,wy+18), fill=(190,155,104,120))
                d.rectangle((x+68,wy,x+81,wy+18), fill=(190,155,104,100))
    d.polygon([(255,860),(465,860),(660,1280),(60,1280)], fill=(*ground,255))
    d.line((255,860,60,1280), fill=(120,106,88,170), width=5)
    d.line((465,860,660,1280), fill=(120,106,88,170), width=5)
    # Story props are drawn into this same environment, never as separate assets.
    if any(k in props for k in ("gate","door","arch","portal")) or any(k in setting for k in ("temple","castle","ruin")):
        d.rectangle((235,510,485,950), fill=(75,72,78,255), outline=(153,135,111,255), width=12)
        d.rectangle((278,570,442,950), fill=(20,26,42,255), outline=(113,102,88,255), width=7)
        d.arc((250,470,470,710),180,360, fill=(183,158,122,255), width=24)
        door_action, door_progress = _prop_state(scene, ("gate", "door", "arch", "portal"), phase)
        door_words = (door_action or action).casefold()
        door_open = 0.0
        if any(k in door_words for k in ("open", "unlock", "swing")):
            door_open = door_progress
        elif "close" in door_words:
            door_open = 1.0 - door_progress
        shift = int(78 * door_open)
        d.polygon([(285,580),(420+shift,590),(420+shift,935),(285,935)],
                  fill=(48,48,58,255))
    if any(k in props for k in ("lantern","lamp","light","candle")):
        lantern_action, lantern_progress = _prop_state(scene, ("lantern", "lamp", "light", "candle"), phase)
        flicker = glow + int(5 * math.sin(phase * math.tau * 5))
        lift = int(48 * lantern_progress) if any(
            word in lantern_action.casefold() for word in ("lift", "raise", "float", "rise")
        ) else 0
        for x,y in ((160,760),(555,790)):
            yy = y - lift
            d.ellipse((x-34-flicker//3,yy-34-flicker//3,x+34+flicker//3,yy+34+flicker//3),
                      fill=(232,168,76,38))
            d.rounded_rectangle((x-12,yy-30,x+12,yy+30),radius=7,
                                fill=(204,139,67,255),outline=(245,207,128,255),width=4)
            d.ellipse((x-5,yy-20,x+5,yy+8),fill=(255,224,151,255))
    if any(k in props for k in ("mirror","window","frame")):
        mirror_action, mirror_progress = _prop_state(scene, ("mirror", "window", "frame"), phase)
        shimmer = int(8 * math.sin(phase * math.tau * 2))
        if any(word in mirror_action.casefold() for word in ("shimmer", "glow", "reflect", "pulse")):
            shimmer += int(10 * mirror_progress)
        d.rounded_rectangle((500+shimmer,420,650+shimmer,690),radius=14,fill=(35,45,61,255),
                            outline=(178,151,105,255),width=12)
        d.polygon([(520+shimmer,450),(625+shimmer,450),(625+shimmer,660),(520+shimmer,660)],
                  fill=(104,133,153,150))
    if any(k in props for k in ("table","desk","altar","chest")):
        table_action, table_progress = _prop_state(scene, ("table", "desk", "altar", "chest"), phase)
        table_words = table_action.casefold()
        shake = int(5 * math.sin(phase * math.tau * 8)) if any(
            word in table_words for word in ("shake", "tremble", "rattle", "vibrate")
        ) else 0
        slide = int(35 * table_progress) if any(
            word in table_words for word in ("slide", "move", "push", "pull")
        ) else 0
        tx = 70 + shake + slide
        d.rectangle((tx,830,tx+190,875),fill=(91,61,43,255))
        d.rectangle((tx+20,870,tx+38,1015),fill=(58,43,37,255))
        d.rectangle((tx+150,870,tx+168,1015),fill=(58,43,37,255))
    if any(k in props for k in ("book","scroll","letter")):
        book_action, book_progress = _prop_state(scene, ("book", "scroll", "letter"), phase)
        opened = book_progress if any(
            word in book_action.casefold() for word in ("open", "unfold", "turn", "reveal")
        ) else 0.0
        page_lift = int(18 * math.sin(phase * math.tau * 2)) if opened > 0 else 0
        d.polygon([(125,805),(205,790),(225,835),(145,850)],
                  fill=(190,165,116,255),outline=(55,43,36,255))
        d.polygon([(173,800),(205,790+page_lift),(225,835),(190,842)],
                  fill=(225,207,164,255),outline=(90,65,48,255))
        d.line((173,800,190,842),fill=(90,65,48,255),width=3)
    if any(k in props for k in ("clock","watch")):
        clock_action, _clock_progress = _prop_state(scene, ("clock", "watch"), phase)
        clock_phase = phase if not any(
            word in clock_action.casefold() for word in ("stop", "freeze")
        ) else 0.0
        angle = clock_phase * math.tau
        d.ellipse((520,300,625,405),fill=(214,198,155,255),
                  outline=(80,65,50,255),width=8)
        d.line((572,352,572+int(37*math.sin(angle)),352-int(37*math.cos(angle))),
               fill=(55,45,40,255),width=6)
        d.line((572,352,572+int(26*math.sin(angle*12)),352-int(26*math.cos(angle*12))),
               fill=(55,45,40,255),width=5)
    if "sword" in props or "blade" in props:
        sword_action, sword_progress = _prop_state(scene, ("sword", "blade"), phase)
        swing = int(42 * math.sin(sword_progress * math.pi)) if any(
            word in sword_action.casefold() for word in ("swing", "raise", "lift", "strike")
        ) else 0
        d.line((390+swing,760,465+swing,650),fill=(190,202,211,255),width=13)
        d.line((382+swing,773,420+swing,748),fill=(145,101,64,255),width=12)
        d.line((405+swing,750,430+swing,770),fill=(211,174,101,255),width=8)
    if "key" in props:
        key_action, _key_progress = _prop_state(scene, ("key",), phase)
        float_y = int(38 * math.sin(phase * math.tau)) if any(
            word in key_action.casefold() for word in ("float", "rise", "lift", "levitate")
        ) else 0
        d.ellipse((505,755-float_y,560,810-float_y),outline=(210,178,112,255),width=12)
        d.line((548,782-float_y,635,850-float_y),fill=(210,178,112,255),width=12)
        d.line((610,830-float_y,625,812-float_y),fill=(210,178,112,255),width=8)
    if any(k in props for k in ("map","parchment","chart")):
        map_action, map_progress = _prop_state(scene, ("map", "parchment", "chart"), phase)
        unfold = map_progress if any(
            word in map_action.casefold() for word in ("unfold", "open", "spread", "reveal")
        ) else 0.0
        width = int(80 + 90 * unfold)
        d.polygon([(455,820),(455+width,790),(455+width+25,900),(480,930)],
                  fill=(203,181,137,255),outline=(80,63,47,255))
        d.line((490,850,610,830),fill=(91,79,62,255),width=4)
        d.line((505,880,620,860),fill=(91,79,62,255),width=4)
    if any(k in props for k in ("stairs","staircase","steps")):
        stair_action, stair_progress = _prop_state(scene, ("stairs", "staircase", "steps"), phase)
        stair_words = stair_action.casefold()
        crumble = int(24 * stair_progress) if any(
            word in stair_words for word in ("crumble", "collapse", "break", "fall")
        ) else 0
        shake = int(4 * math.sin(phase * math.tau * 7)) if any(
            word in stair_words for word in ("shake", "tremble", "rattle")
        ) else 0
        for i in range(5):
            y=900+i*55 + (crumble if i > 1 else 0) + shake
            d.rectangle((430-i*28,y,590+i*18,y+28),
                        fill=(85,82,83,255),outline=(154,139,119,255),width=3)
    if any(k in props for k in ("bridge","footbridge")):
        bridge_action, bridge_progress = _prop_state(scene, ("bridge", "footbridge"), phase)
        bridge_words = bridge_action.casefold()
        bridge_sway = int(12 * math.sin(phase * math.tau * 2)) if any(
            word in bridge_words for word in ("sway", "swing", "bend", "shake")
        ) else int(wind)
        d.arc((40+bridge_sway,700,340+bridge_sway,1030),180,360,
              fill=(105,75,53,255),width=28)
        for x in range(80,300,42):
            d.line((x+bridge_sway,850,x+bridge_sway,920),fill=(127,91,61,255),width=8)
    if any(k in props for k in ("statue","sculpture","idol")):
        statue_action, statue_progress = _prop_state(scene, ("statue", "sculpture", "idol"), phase)
        statue_words = statue_action.casefold()
        turn = int(18 * math.sin(statue_progress * math.pi)) if any(
            word in statue_words for word in ("turn", "rotate", "look")
        ) else 0
        shake = int(4 * math.sin(phase * math.tau * 6)) if any(
            word in statue_words for word in ("shake", "tremble", "move")
        ) else 0
        sx = turn + shake
        d.ellipse((535+sx,600,625+sx,710),fill=(125,126,127,255))
        d.polygon([(550+sx,700),(610+sx,700),(640+sx,850),(520+sx,850)],
                  fill=(110,112,117,255))
        d.rectangle((510,850,650,885),fill=(76,77,82,255))
    known = ("gate","door","arch","portal","lantern","lamp","light","candle",
             "mirror","window","frame","table","desk","altar","chest","book",
             "scroll","letter","clock","watch","sword","blade","key","map",
             "parchment","chart","stairs","staircase","steps","bridge",
             "footbridge","statue","sculpture","idol")
    unknown = [str(item) for item in scene.get("background_props", [])
               if not any(word in str(item).casefold() for word in known)]
    for index, item in enumerate(unknown[:4]):
        prop_action, prop_progress = _prop_state(scene, (item.casefold(),), phase)
        prop_words = prop_action.casefold()
        px = 85 + (index % 2) * 500
        py = 650 + (index // 2) * 180
        dx = int(42 * prop_progress) if any(
            word in prop_words for word in ("move", "slide", "roll", "push", "pull")
        ) else 0
        dy = -int(42 * prop_progress) if any(
            word in prop_words for word in ("float", "rise", "lift", "levitate")
        ) else int(42 * prop_progress) if any(
            word in prop_words for word in ("fall", "drop", "descend")
        ) else 0
        shake = int(5 * math.sin(phase * math.tau * 7)) if any(
            word in prop_words for word in ("shake", "tremble", "rattle", "vibrate")
        ) else 0
        px += dx + shake
        py += dy
        d.rounded_rectangle((px,py,px+105,py+78),radius=12,
                            fill=(105,91,78,255),outline=(188,158,116,255),width=5)
        d.ellipse((px+30,py+15,px+75,py+60),outline=(215,190,145,255),width=5)
    # Atmospheric movement follows the timed environment action.
    for i in range(12):
        x = (i*67 + int(phase*180)) % WIDTH
        y = 360 + (i*83) % 570
        d.ellipse((x,y,x+3,y+3),fill=(245,218,157,90))
    # Setting-specific landmarks and fine textures create distinct, readable scenes.
    if any(word in setting for word in ("forest", "wood", "grove", "tree")):
        for i in range(16):
            lx = (i * 83 + 29) % LOGICAL_WIDTH
            ly = 560 + (i * 47) % 430
            leaf = (55 + (i % 3) * 13, 91 + (i % 4) * 12, 67 + (i % 2) * 15, 165)
            d.ellipse((lx-18,ly-12,lx+22,ly+16), fill=leaf)
            d.line((lx,ly+8,lx-8,ly+34), fill=(91,105,72,180), width=2)
    elif any(word in setting for word in ("cave", "tunnel", "mine", "underground")):
        for i in range(12):
            lx = (i * 71 + 17) % LOGICAL_WIDTH
            length = 34 + (i % 4) * 19
            d.polygon([(lx-12,0),(lx+12,0),(lx+4,length),(lx-4,length+8)],
                      fill=(63,70,83,210))
            d.line((lx,length//2,lx+3,length), fill=(117,126,139,150), width=2)
    elif any(word in setting for word in ("room", "house", "hall", "corridor", "castle", "temple")):
        d.line((35,420,685,420), fill=(143,123,104,95), width=3)
        for lx in (70,650):
            d.rectangle((lx,440,lx+10,900), fill=(87,76,72,150))
            d.ellipse((lx-12,430,lx+22,465), fill=(225,177,99,115))
    elif any(word in setting for word in ("city", "street", "village", "market")):
        for i in range(24):
            lx = 35 + (i * 97) % 650
            ly = 650 + (i * 53) % 190
            d.rounded_rectangle((lx,ly,lx+10,ly+18), radius=2,
                                fill=(238,190,112,130))
    else:
        for i in range(18):
            lx = (i * 89 + 31) % LOGICAL_WIDTH
            ly = 710 + (i * 61) % 360
            d.ellipse((lx,ly,lx+5,ly+5), fill=(184,193,205,105))
    for i in range(22):
        lx = (i * 67 + 13) % LOGICAL_WIDTH
        ly = 1030 + (i * 31) % 210
        d.line((lx,ly,lx+9+(i%4)*3,ly-3), fill=(181,165,139,75), width=2)
    _draw_nepali_cultural_details(d, scene, phase)
    _draw_environment_atmosphere(d, phase, environment_words)
    return image



def _font(size, bold=False):
    candidates = [
        "/data/data/com.termux/files/usr/share/fonts/TTF/DejaVuSans-Bold.ttf" if bold
        else "/data/data/com.termux/files/usr/share/fonts/TTF/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold
        else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ]
    for path in candidates:
        if Path(path).is_file():
            return ImageFont.truetype(path, size=size)
    return ImageFont.load_default()



def _draw_caption(frame, caption, font):
    """Draw one restrained, bottom-centered word caption without covering the scene."""
    if not caption:
        return
    draw = ImageDraw.Draw(frame, "RGBA")
    box = draw.textbbox((0, 0), caption, font=font, stroke_width=1)
    width, height = box[2] - box[0], box[3] - box[1]
    if width > int(WIDTH * 0.82):
        return
    x = (WIDTH - width) // 2
    y = int(HEIGHT * 0.82)
    pad_x, pad_y = 22, 12
    draw.rounded_rectangle(
        (x - pad_x, y - pad_y, x + width + pad_x, y + height + pad_y),
        radius=15, fill=(7, 10, 18, 172), outline=(224, 190, 126, 78), width=1
    )
    draw.text((x, y), caption, font=font,
              fill=(255, 224, 151, 255), stroke_width=1,
              stroke_fill=(0, 0, 0, 190))


def _probe_audio(path):
    """Read and validate narration duration before rendering."""
    result = subprocess.run(
        ["ffprobe","-v","error","-show_entries","format=duration",
         "-of","default=noprint_wrappers=1:nokey=1",str(path)],
        check=True,capture_output=True,text=True,timeout=45
    )
    value = float(result.stdout.strip())
    if not 0 < value < 180:
        raise RuntimeError("Narration duration is outside renderer limits.")
    return value



def _quarantine_render_artifact(path):
    path = Path(path)
    if path.is_symlink():
        raise PermissionError("Render recovery artifact is a symbolic link.")
    if not path.exists():
        return None
    quarantine = path.parent / "recovery_quarantine"
    if quarantine.is_symlink():
        raise PermissionError("Render recovery quarantine is unsafe.")
    quarantine.mkdir(parents=True, exist_ok=True)
    destination = quarantine / (path.name + ".recovery")
    suffix = 1
    while destination.exists() or destination.is_symlink():
        destination = quarantine / (path.name + ".recovery." + str(suffix))
        suffix += 1
    os.replace(path, destination)
    return destination


def _valid_delivery_mp4(path, width, height, fps, minimum_bytes=20000):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size < minimum_bytes:
        return False
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        return False
    try:
        result = subprocess.run(
            [ffprobe, "-v", "error", "-show_entries",
             "stream=codec_type,codec_name,width,height,r_frame_rate",
             "-show_entries", "format=duration", "-of", "json", str(path)],
            check=False, capture_output=True, text=True, timeout=60
        )
        if result.returncode != 0:
            return False
        info = json.loads(result.stdout)
        streams = info.get("streams", [])
        video = next((x for x in streams if x.get("codec_type") == "video"), None)
        audio = next((x for x in streams if x.get("codec_type") == "audio"), None)
        duration = float(info.get("format", {}).get("duration", 0) or 0)
        return bool(
            video and video.get("codec_name") == "h264"
            and video.get("width") == width and video.get("height") == height
            and video.get("r_frame_rate") == f"{fps}/1"
            and audio and audio.get("codec_name") == "aac" and duration > 0
        )
    except Exception:
        return False


def render_illustrated_2d_video(job_id):
    """Dispatch An to Stickmen and retain the Cf scene renderer."""
    require_approval(job_id, "idea")
    job = load_job(job_id)
    from pipeline.niche_config import resolve_production_mode
    mode = resolve_production_mode(job)
    if mode == AN:
        from pipeline.stickmen_renderer import render_stickmen_video
        return render_stickmen_video(job_id)
    script = read_script(job_id)
    plan_path = job_dir(job_id) / "script" / "animation_2d.json"
    if not plan_path.is_file():
        build_animation_plan(job_id)
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    script_path = job_dir(job_id) / "script" / "script.json"
    digest = hashlib.sha256(script_path.read_bytes()).hexdigest()
    if plan.get("source_script_sha256") != digest:
        raise ValueError("Animation plan no longer matches the approved script.")
    if plan.get("animation_schema_version") != 1:
        raise ValueError("Unsupported animation plan version.")

    folder = job_dir(job_id)
    audio = folder / "audio" / "narration.wav"
    if not audio.is_file():
        raise FileNotFoundError("Narration WAV is missing.")
    scenes = plan.get("scenes", [])
    if not scenes:
        raise ValueError("Animation plan contains no scenes.")
    backgrounds = []
    if mode == CF:
        backgrounds = [folder / "images" / scene["background_plate"] for scene in scenes]
        if any(not path.is_file() for path in backgrounds):
            raise FileNotFoundError("One or more illustrated scene background plates are missing.")
    fps = int(plan.get("frame_rate", 30))
    if (mode == AN and fps != 24) or (mode == CF and fps != 30):
        raise ValueError("Animation frame rate does not match the selected Admin mode.")

    final_dir = folder / "final"
    final_dir.mkdir(parents=True, exist_ok=True)
    output = final_dir / (re.sub(r"[^A-Za-z0-9_-]+","_",script.get("title","Mythveil")).strip("_")[:70] + ".mp4")
    telegram_expected = final_dir / (output.stem + "_telegram.mp4")
    for partial in (output, telegram_expected):
        if partial.exists() or partial.is_symlink():
            _quarantine_render_artifact(partial)
    unexpected = [p for p in final_dir.glob("*.mp4") if p not in (output, telegram_expected)]
    if unexpected:
        raise FileExistsError("Unexpected MP4 artifacts exist in the final folder; refusing to mix jobs.")
    render_dir = folder / "render"
    render_dir.mkdir(exist_ok=True)
    duration = _probe_audio(audio)
    from pipeline.niche_config import resolve_target_duration, MAX_SHORTS_DURATION_SECONDS, SHORTS_MIN_AUDIO_SECONDS
    target_duration = resolve_target_duration(job)
    minimum_duration = SHORTS_MIN_AUDIO_SECONDS if target_duration >= 170 else max(55, target_duration - 15)
    maximum_duration = min(target_duration, MAX_SHORTS_DURATION_SECONDS) if job.get("video_profile", "youtube_shorts") == "youtube_shorts" else target_duration + 25
    if not minimum_duration <= duration <= maximum_duration:
        raise ValueError(f"Rendered narration must be {minimum_duration}-{maximum_duration} seconds for the saved job contract; got {duration:.2f}.")
    total_frames = round(duration * fps)
    weights = [max(1, int(scene["frame_count"])) for scene in scenes]
    weight_sum = sum(weights)
    frame_counts = [max(1, round(total_frames*w/weight_sum)) for w in weights]
    frame_counts[-1] += total_frames - sum(frame_counts)
    if any(n < 1 for n in frame_counts):
        raise RuntimeError("Scene timing cannot fit the narration duration.")

    ffmpeg = os.environ.get("MYTHVEIL_FFMPEG", "ffmpeg")
    mixed_audio, _mix_info = _build_cinematic_audio_mix(
        job_id, script, audio, duration,
        [n/fps for n in frame_counts], render_dir, ffmpeg
    )
    timeline_path = folder / "audio" / "audio_timeline.json"
    if not timeline_path.is_file():
        raise FileNotFoundError("Measured narration timeline is required for subtitle synchronization.")
    subtitle_path = folder / "audio" / "narration_words.ass"
    write_word_subtitles(timeline_path, subtitle_path, expected_text=script.get("narration"), audio_duration=duration)
    subtitle_srt = folder / "audio" / "narration_words.srt"
    write_srt_subtitles(timeline_path, subtitle_srt, expected_text=script.get("narration"), audio_duration=duration)
    caption_events = word_events_from_timeline(timeline_path, expected_text=script.get("narration"), audio_duration=duration)
    caption_index = 0
    caption_font = _font(45, True)
    transition_frames = max(1, round(fps * 0.22))
    previous_scene_frame = None
    command = [
        ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
        "-f", "rawvideo", "-pix_fmt", "rgb24",
        "-s", f"{OUTPUT_WIDTH}x{OUTPUT_HEIGHT}", "-r", str(fps), "-i", "pipe:0",
        "-i", str(mixed_audio), "-map", "0:v:0", "-map", "1:a:0",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "21",
        "-pix_fmt", "yuv420p", "-r", str(fps),
        "-c:a", "aac", "-b:a", "192k", "-t", f"{duration:.3f}",
        "-movflags", "+faststart", str(output)
    ]
    set_stage(job_id, "render", "running",
              "Rendering " + ("An Stickmen animation at 24 FPS without image providers."
                              if mode == AN else
                              "Cf illustrated animation with connected poses and in-between frames."))
    process = None
    try:
        process = subprocess.Popen(command, stdin=subprocess.PIPE,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        scene_start = 0
        for scene_index, (scene, count) in enumerate(zip(scenes, frame_counts)):
            if mode == AN:
                background = None
            else:
                bg_path = backgrounds[scene_index]
                with Image.open(bg_path) as source:
                    background = source.convert("RGB").resize((WIDTH,HEIGHT),Image.Resampling.LANCZOS)
            tracks = scene.get("character_tracks", [])
            for local_frame in range(count):
                if mode == AN:
                    frame = _procedural_environment(scene, local_frame, count)
                else:
                    frame = background.copy()
                    _draw_illustrated_atmosphere(
                        frame, scene, local_frame / max(1, count - 1)
                    )
                for actor_index, track in enumerate(tracks):
                    sample = sample_keyframes(track, local_frame, count)
                    scene_duration = max(0.001, float(scene["duration_seconds"]))
                    sample["audio_t"] = (local_frame / fps) / scene_duration
                    sample["speaking"] = _is_speaking_at(
                        sample["audio_t"], track.get("speaking_intervals", [])
                    )
                    actor = next((x for x in plan["character_registry"]
                                  if x["character_id"] == track["character_id"]), None)
                    if actor is None:
                        raise ValueError("Animation track references an unknown character.")
                    _draw_character(frame, actor, sample, local_frame, count,
                                    actor_index, len(tracks))
                absolute_time = (scene_start + local_frame) / fps
                while caption_index < len(caption_events) and caption_events[caption_index][1] <= absolute_time:
                    caption_index += 1
                caption = ""
                if caption_index < len(caption_events):
                    start, end, word = caption_events[caption_index]
                    if start <= absolute_time < end:
                        caption = word
                _draw_caption(frame, caption, caption_font)
                frame = _blend_scene_transition(
                    previous_scene_frame, frame, local_frame,
                    min(transition_frames, max(1, count // 4))
                )
                process.stdin.write(_to_output_frame(frame).tobytes())
                if local_frame == count - 1:
                    previous_scene_frame = frame.copy()
            scene_start += count

        process.stdin.close()
        stderr = process.stderr.read().decode("utf-8", errors="replace")[-4000:]
        code = process.wait(timeout=3600)
        if code != 0:
            raise RuntimeError("FFmpeg animation render failed: " + stderr[-1800:])
        if not output.is_file() or output.stat().st_size < 20000:
            raise RuntimeError("Rendered MP4 is missing or too small.")
        probe = subprocess.run(
            ["ffprobe","-v","error","-show_entries","stream=codec_type,codec_name,width,height,r_frame_rate",
             "-show_entries","format=duration","-of","json",str(output)],
            check=True,capture_output=True,text=True,timeout=60
        )
        info = json.loads(probe.stdout)
        video = next((x for x in info.get("streams",[]) if x.get("codec_type")=="video"),None)
        actual = float(info.get("format",{}).get("duration",0) or 0)
        if (not video or video.get("codec_name")!="h264"
            or video.get("width")!=OUTPUT_WIDTH or video.get("height")!=OUTPUT_HEIGHT
            or actual>MAX_SHORTS_DURATION_SECONDS or abs(actual-duration)>0.35
            or (mode == AN and video.get("r_frame_rate") != "24/1")):
            raise RuntimeError("Final MP4 failed resolution, codec or duration validation.")

        telegram_output = final_dir / (output.stem + "_telegram.mp4")
        if telegram_output.exists():
            raise FileExistsError("Telegram export already exists; refusing overwrite.")
        telegram_video_bitrate = max(
            350_000,
            min(4_000_000, int((46_000_000 * 8 / duration) - 128_000))
        )
        telegram_command = [
            ffmpeg, "-hide_banner", "-loglevel", "error", "-i", str(output),
            "-map", "0:v:0", "-map", "0:a:0",
            "-c:v", "libx264", "-preset", "veryfast",
            "-b:v", str(telegram_video_bitrate),
            "-maxrate", str(int(telegram_video_bitrate * 1.1)),
            "-bufsize", str(telegram_video_bitrate * 2),
            "-pix_fmt", "yuv420p", "-r", str(fps),
            "-c:a", "aac", "-b:a", "96k", "-ac", "2",
            "-movflags", "+faststart", str(telegram_output)
        ]
        subprocess.run(telegram_command, check=True, timeout=1800,
                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        if not telegram_output.is_file() or telegram_output.stat().st_size > 48_000_000:
            _quarantine_render_artifact(telegram_output)
            raise RuntimeError("Telegram-ready MP4 failed the 49 MiB size limit.")
        telegram_probe = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries",
             "stream=codec_type,codec_name,width,height,r_frame_rate",
             "-show_entries", "format=duration", "-of", "json", str(telegram_output)],
            check=True, capture_output=True, text=True, timeout=60
        )
        telegram_info = json.loads(telegram_probe.stdout)
        telegram_video = next((x for x in telegram_info.get("streams", [])
                               if x.get("codec_type") == "video"), None)
        telegram_audio = next((x for x in telegram_info.get("streams", [])
                               if x.get("codec_type") == "audio"), None)
        telegram_actual = float(telegram_info.get("format", {}).get("duration", 0) or 0)
        if (not telegram_video or telegram_video.get("codec_name") != "h264"
            or telegram_video.get("width") != OUTPUT_WIDTH or telegram_video.get("height") != OUTPUT_HEIGHT
            or telegram_actual <= 0 or telegram_actual > MAX_SHORTS_DURATION_SECONDS
            or abs(telegram_actual-actual) > 0.75
            or not telegram_audio or telegram_audio.get("codec_name") != "aac"
            or (mode == AN and telegram_video.get("r_frame_rate") != "24/1")):
            _quarantine_render_artifact(telegram_output)
            raise RuntimeError("Telegram export failed H.264/AAC/resolution/frame-rate validation.")

        job = load_job(job_id)
        job.setdefault("outputs",{})["video"] = str(output)
        job["outputs"]["subtitles"] = str(subtitle_path)
        job["outputs"]["subtitle_sidecar"] = str(subtitle_srt)
        job["outputs"]["subtitle_word_count"] = len(caption_events)
        job["outputs"]["subtitles_burned_in"] = True
        job["outputs"]["narration_timeline"] = str(timeline_path)
        job["outputs"]["telegram_video"] = str(telegram_output)
        job["outputs"]["telegram_video_bytes"] = telegram_output.stat().st_size
        job["outputs"]["renderer"] = ("mythveil_cf_illustrated_pillow_ffmpeg"
                                      if mode == AN else
                                      "mythveil_illustrated_2d_pillow_ffmpeg")
        job["outputs"]["animation_style"] = ("cf_illustrated_animation"
                                             if mode == AN else
                                             "illustrated_2d_keypose")
        job["outputs"]["video_resolution"] = f"{OUTPUT_WIDTH}x{OUTPUT_HEIGHT}"
        job["outputs"]["frame_rate"] = fps
        save_job(job)
        set_stage(job_id,"render","complete",
                  "Final MP4 and separate Telegram-ready H.264/AAC export validated; no upload was started.")

        # Keep the master and Telegram export inside the private Mythveil job folder.
        # Never copy or media-index production videos in Android Gallery.
        return output
    except Exception as exc:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait()
        fail_job(job_id,"render",f"{type(exc).__name__}: {exc}")
        raise
