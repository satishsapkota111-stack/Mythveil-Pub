"""Validated subtitle generation shared by every Mythveil video renderer.

The narration timeline is authoritative. Missing, malformed, incomplete, overlapping,
or out-of-audio timelines fail closed; renderers must never silently invent captions.
Word boundaries are estimated inside measured spoken-segment intervals until a
forced-alignment backend is configured.
"""
from __future__ import annotations

import json
import math
import os
import re
from pathlib import Path


def _tokens(value: str) -> list[str]:
    """Normalize words for transcript-coverage checks across punctuation variants."""
    return re.findall(r"[^\W_]+(?:['’][^\W_]+)*", str(value).casefold(), flags=re.UNICODE)


def _syllable_weight(word: str) -> float:
    letters = re.sub(r"[^A-Za-z0-9]", "", word).casefold()
    vowel_groups = len(re.findall(r"[aeiouy]+", letters))
    return max(1.0, float(vowel_groups), min(len(letters), 10) * 0.22)


def word_events_from_timeline(timeline, expected_text=None, audio_duration=None):
    """Validate the measured timeline and return chronological word-level events."""
    if isinstance(timeline, (str, Path)):
        source = Path(timeline)
        if source.is_symlink() or not source.is_file():
            raise FileNotFoundError("Measured narration timeline is missing or unsafe.")
        timeline = json.loads(source.read_text(encoding="utf-8"))
    if not isinstance(timeline, dict) or timeline.get("schema_version") not in {1, 2}:
        raise ValueError("Unsupported narration timeline schema.")
    segments = timeline.get("segments")
    if not isinstance(segments, list) or not segments:
        raise ValueError("Narration timeline has no measured speech segments.")

    declared_duration = timeline.get("duration_seconds")
    if declared_duration is not None:
        declared_duration = float(declared_duration)
        if not math.isfinite(declared_duration) or declared_duration <= 0:
            raise ValueError("Narration timeline declares an invalid duration.")
    if audio_duration is not None:
        audio_duration = float(audio_duration)
        if not math.isfinite(audio_duration) or audio_duration <= 0:
            raise ValueError("Narration audio has an invalid duration.")
        if declared_duration is not None and abs(declared_duration - audio_duration) > max(0.25, audio_duration * 0.005):
            raise ValueError("Measured narration timeline duration does not match the final audio.")
    limit = audio_duration if audio_duration is not None else declared_duration

    events = []
    transcript_parts = []
    previous_end = 0.0
    for index, segment in enumerate(segments, 1):
        if not isinstance(segment, dict):
            raise ValueError(f"Narration timeline segment {index} is not an object.")
        text = str(segment.get("text", "")).strip()
        if not text:
            raise ValueError(f"Narration timeline segment {index} has no spoken text.")
        try:
            start = float(segment["start_seconds"])
            end = float(segment["end_seconds"])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise ValueError(f"Narration timeline segment {index} has invalid timing.") from exc
        if (not math.isfinite(start) or not math.isfinite(end) or start < 0
                or end <= start or start < previous_end - 0.001):
            raise ValueError("Narration timeline contains invalid, unordered, or overlapping speech intervals.")
        if limit is not None and end > limit + 0.05:
            raise ValueError("Narration timeline extends beyond the actual audio duration.")
        words = re.findall(r"\S+", text)
        if not words:
            raise ValueError(f"Narration timeline segment {index} contains no words.")
        transcript_parts.append(text)
        weights = [_syllable_weight(word) for word in words]
        total_weight = sum(weights)
        span = end - start
        cursor = start
        for word_index, (word, weight) in enumerate(zip(words, weights)):
            finish = end if word_index == len(words) - 1 else cursor + span * weight / total_weight
            if not math.isfinite(finish) or finish - cursor < 0.005:
                raise ValueError("Narration interval is too short to subtitle every word safely.")
            events.append((cursor, finish, word))
            cursor = finish
        previous_end = end

    if expected_text is not None and _tokens(" ".join(transcript_parts)) != _tokens(expected_text):
        raise ValueError("Measured subtitle transcript does not exactly cover the approved narration.")
    if not events:
        raise ValueError("No word-level subtitle events could be built.")
    if limit is not None and events[-1][1] > limit + 0.05:
        raise ValueError("Final subtitle event exceeds the audio duration.")
    return events


def _ass_time(seconds: float) -> str:
    centiseconds = max(0, int(round(float(seconds) * 100)))
    hours, centiseconds = divmod(centiseconds, 360000)
    minutes, centiseconds = divmod(centiseconds, 6000)
    whole, centiseconds = divmod(centiseconds, 100)
    return f"{hours}:{minutes:02d}:{whole:02d}.{centiseconds:02d}"


def _ass_escape(value: str) -> str:
    safe = str(value).replace("\\", "／").replace("{", "｛").replace("}", "｝")
    return safe.replace("\n", " ").replace("\r", " ")


def _atomic_write(target: Path, content: str):
    if target.is_symlink():
        raise PermissionError("Refusing to replace a subtitle symlink.")
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(target.name + ".tmp")
    if temporary.is_symlink():
        raise PermissionError("Unsafe temporary subtitle path.")
    temporary.write_text(content, encoding="utf-8")
    os.replace(temporary, target)


def write_word_subtitles(timeline_path, output_path, expected_text=None, audio_duration=None):
    """Atomically write one ASS event per validated spoken word."""
    events = word_events_from_timeline(timeline_path, expected_text, audio_duration)
    target = Path(output_path)
    if target.suffix.casefold() != ".ass":
        raise ValueError("The word subtitle renderer writes .ass files only.")
    header = """[Script Info]
Title: Mythveil Word Captions
ScriptType: v4.00+
WrapStyle: 2
ScaledBorderAndShadow: yes
PlayResX: 1080
PlayResY: 1920
YCbCr Matrix: TV.709

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Word,DejaVu Sans,58,&H0038D8FF,&H00FFFFFF,&HCC000000,&H990B1018,1,0,0,0,100,100,0,0,3,1,0,2,88,88,245,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
"""
    rows = []
    for start, end, word in events:
        if end <= start:
            raise RuntimeError("Invalid word subtitle event.")
        rows.append("Dialogue: 0," + _ass_time(start) + "," + _ass_time(end)
                    + ",Word,,0,0,0,,{\\fad(55,45)}" + _ass_escape(word))
    content = header + "\n".join(rows) + "\n"
    _atomic_write(target, content)
    written = target.read_text(encoding="utf-8")
    if len(re.findall(r"(?m)^Dialogue:", written)) != len(events):
        raise RuntimeError("ASS subtitle file failed event-count validation.")
    return target


def _srt_time(seconds: float) -> str:
    milliseconds = max(0, int(round(float(seconds) * 1000)))
    hours, milliseconds = divmod(milliseconds, 3600000)
    minutes, milliseconds = divmod(milliseconds, 60000)
    whole, milliseconds = divmod(milliseconds, 1000)
    return f"{hours:02d}:{minutes:02d}:{whole:02d},{milliseconds:03d}"


def write_srt_subtitles(timeline_path, output_path, expected_text=None, audio_duration=None):
    """Write a UTF-8 SRT sidecar from the same validated word events as the burn-in."""
    events = word_events_from_timeline(timeline_path, expected_text, audio_duration)
    target = Path(output_path)
    if target.suffix.casefold() != ".srt":
        raise ValueError("Subtitle sidecars must use the .srt extension.")
    rows = []
    for index, (start, end, word) in enumerate(events, 1):
        rows.extend((str(index), _srt_time(start) + " --> " + _srt_time(end), word, ""))
    _atomic_write(target, "\n".join(rows) + "\n")
    if len(re.findall(r"(?m)^\d+$", target.read_text(encoding="utf-8"))) != len(events):
        raise RuntimeError("SRT subtitle sidecar failed event-count validation.")
    return target


def word_subtitle_video_filter(subtitle_path):
    """Return the isolated ASS/libass filter for the new word-caption renderer."""
    target = Path(subtitle_path)
    if target.is_symlink() or not target.is_file() or target.stat().st_size < 100:
        raise FileNotFoundError("Validated ASS subtitle file is missing or empty.")
    path = str(target.resolve())
    path = path.replace("\\", "\\\\").replace(":", "\\:").replace("'", "\\'")
    return "ass=filename='" + path + "'"
