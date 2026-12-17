import copy
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

from production_modes import CF, AN, AG, normalize_production_mode

YOUTUBE_SHORTS_PROFILE = "youtube_shorts"
YOUTUBE_LONG_FORM_PROFILE = "youtube_long_form"
MAX_SHORTS_DURATION_SECONDS = 180
DEFAULT_SHORTS_DURATION_SECONDS = 120
MIN_STORY_SHORTS_DURATION_SECONDS = 90
SHORTS_MIN_NARRATION_WORDS = 460
SHORTS_MAX_NARRATION_WORDS = 500
SHORTS_MIN_AUDIO_SECONDS = 165


def youtube_shorts_job_fields():
    """Explicit format contract stored on every new job."""
    return {
        "video_profile": YOUTUBE_SHORTS_PROFILE,
        "target_duration_seconds": DEFAULT_SHORTS_DURATION_SECONDS,
        "min_duration_seconds": MIN_STORY_SHORTS_DURATION_SECONDS,
        "max_duration_seconds": MAX_SHORTS_DURATION_SECONDS,
        "target_duration_is_soft": True,
        "duration_policy_version": 2,
        "aspect_ratio": "9:16",
    }


def resolve_target_duration(job, niche=None):
    """Resolve from job metadata, never infer duration from video content."""
    job = job if isinstance(job, dict) else {}
    rules = niche.get("script_rules", {}) if isinstance(niche, dict) else {}
    raw = (job.get("target_duration_seconds") or job.get("duration_seconds")
           or job.get("video_duration_seconds") or rules.get("target_duration_seconds"))
    if raw is None:
        # Legacy How/What If jobs predate the explicit Shorts contract.
        raw = 90 if job.get("pipeline") in {"how_documentary", "whatif_documentary", "why_documentary"} else DEFAULT_SHORTS_DURATION_SECONDS
    try:
        target = int(float(raw))
    except (TypeError, ValueError, OverflowError):
        raise ValueError("Job target_duration_seconds must be numeric.")
    if target < 30:
        raise ValueError("Video target duration must be at least 30 seconds.")
    profile = str(job.get("video_profile") or YOUTUBE_SHORTS_PROFILE)
    if profile == YOUTUBE_SHORTS_PROFILE:
        maximum = int(job.get("max_duration_seconds") or MAX_SHORTS_DURATION_SECONDS)
        if maximum > MAX_SHORTS_DURATION_SECONDS or target > maximum:
            raise ValueError("YouTube Shorts jobs cannot exceed 180 seconds.")
        # Policy v2 is the new story-first Shorts contract: the 120-second
        # target is soft, but the 90-second floor prevents short scripts from
        # being accepted as finished Shorts. Legacy jobs retain their saved
        # duration behavior because they do not carry policy version 2.
        if int(job.get("duration_policy_version", 1) or 1) >= 2:
            configured_minimum = int(
                job.get("min_duration_seconds") or MIN_STORY_SHORTS_DURATION_SECONDS
            )
            minimum = max(MIN_STORY_SHORTS_DURATION_SECONDS, configured_minimum)
            if minimum > MAX_SHORTS_DURATION_SECONDS:
                raise ValueError("New Shorts minimum duration cannot exceed 180 seconds.")
            if target < minimum:
                raise ValueError(
                    f"New story-first Shorts must target at least {minimum} seconds."
                )
    elif profile == YOUTUBE_LONG_FORM_PROFILE:
        if target > 240:
            raise ValueError("Long-form target exceeds Mythveil's configured 240-second job limit.")
    else:
        raise ValueError("Unknown video_profile; choose youtube_shorts or youtube_long_form.")
    return target


def narration_word_range(target_duration, job=None):
    """Versioned word budget; new Shorts are story-driven, not padded."""
    target = int(target_duration)
    job = job if isinstance(job, dict) else {}
    if int(job.get("duration_policy_version", 1) or 1) >= 2 and str(job.get("video_profile") or YOUTUBE_SHORTS_PROFILE) == YOUTUBE_SHORTS_PROFILE:
        return 225, 450
    if 140 <= target <= 180:
        return SHORTS_MIN_NARRATION_WORDS, SHORTS_MAX_NARRATION_WORDS
    if target > 180:
        return int(round(target * 2.55)), int(round(target * 2.8))
    minimum = max(120, int(round(target * 2.2)))
    return minimum, max(minimum + 20, int(round(target * 2.6)))


def validate_story_audio_duration(actual_duration, job):
    """Enforce the 90-180 second delivered-audio window for new Shorts only."""
    job = job if isinstance(job, dict) else {}
    profile = str(job.get("video_profile") or YOUTUBE_SHORTS_PROFILE)
    policy_version = int(job.get("duration_policy_version", 1) or 1)
    try:
        actual = float(actual_duration)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("Measured narration duration must be numeric.") from exc
    if not math.isfinite(actual) or actual <= 0:
        raise ValueError("Measured narration duration must be finite and positive.")
    if profile != YOUTUBE_SHORTS_PROFILE or policy_version < 2:
        return actual

    # Reuse the metadata validation so the target and ceiling are checked
    # consistently with script generation and script acceptance.
    resolve_target_duration(job)
    configured_minimum = int(
        job.get("min_duration_seconds") or MIN_STORY_SHORTS_DURATION_SECONDS
    )
    minimum = max(MIN_STORY_SHORTS_DURATION_SECONDS, configured_minimum)
    maximum = int(job.get("max_duration_seconds") or MAX_SHORTS_DURATION_SECONDS)
    if minimum > maximum:
        raise ValueError("New story-first Shorts audio duration bounds are inconsistent.")
    if actual < minimum:
        raise ValueError(
            f"New story-first Shorts audio must be at least {minimum} seconds; "
            f"measured {actual:.2f} seconds."
        )
    if actual > maximum:
        raise ValueError(
            f"New story-first Shorts audio cannot exceed {maximum} seconds; "
            f"measured {actual:.2f} seconds."
        )
    return actual


def build_creator_topic_config(production_mode):
    """Build a complete neutral topic config using the Admin-assigned renderer."""
    try:
        production_mode = normalize_production_mode(production_mode)
    except ValueError as exc:
        raise PermissionError("Admin production mode must be Cf, An or Ag.") from exc

    # Shared story prompts never prescribe a renderer. Mode is consumed
    # only after approval by the selected visual-production branch.
    visual_style = (
        "Describe story-grounded settings, subjects, props, visible actions, "
        "camera framing and mood. Do not prescribe a rendering technology, "
        "animation method, image-generation model or provider-specific art style; "
        "Cf, An and Ag add their own visual-production prompts after script approval."
    )

    return {
        "schema_version": 1,
        "niche_id": "creator_submitted_topic",
        "display_name": "Creator submitted topic",
        "description": "A creator-supplied original story premise.",
        "topic_categories": ["Creator submitted topic"],
        "content_types": ["Original Fiction"],
        "trend_rules": {"idea_types": ["Original Fiction"]},
        "script_rules": {
            "target_duration_seconds": DEFAULT_SHORTS_DURATION_SECONDS,
            "style": (
                "Compelling cinematic storytelling with a strong hook, clear stakes "
                "and satisfying payoff. Let mood, genre, pacing and visual tone "
                "follow the Creator's actual topic; darkness, horror and mystery "
                "are optional, never default requirements."
            ),
            "visual_style": visual_style,
            "truth_policy": (
                "All invented stories must be clearly fictional. Never "
                "fabricate real events, submissions, sources or folklore claims."
            ),
            "content_type_labels": {"Original Fiction": "A fictional story."},
        },
        "metadata_rules": {
            "brand": "Mythveil",
            "fiction_disclosure_required": True,
            "platforms": ["youtube", "tiktok", "instagram"],
            "hashtag_seed": ["Mythveil", "OriginalStories", "ShortVideos"],
            "youtube_category": "Entertainment",
            "youtube_tags": ["shorts", "cinematic storytelling"],
            "youtube_follow_text": "Subscribe to Mythveil for more original stories.",
            "disclosure_text": {"Original Fiction": "A fictional story."},
            "platform_follow_text": {
                "tiktok": "",
                "instagram": "Follow @Mythveil for more original stories.",
            },
            "hashtags_excluded_when_disclosure_disabled": ["fiction", "fictional"],
        },
        "voice_rules": {
            "preferred_roles": ["adult_male", "adult_female", "boy_like", "girl_like"]
        },
    }


def load_niche_config(path=None):
    if not path:
        raise ValueError(
            "An explicit Admin-derived niche configuration is required. "
            "Default niche fallback is disabled."
        )
    source = Path(path).expanduser()
    data = json.loads(source.read_text(encoding="utf-8"))

    if not isinstance(data, dict) or data.get("schema_version") != 1:
        raise ValueError("Unsupported niche configuration.")

    required = ("niche_id", "display_name", "topic_categories", "script_rules")
    if any(not data.get(key) for key in required):
        raise ValueError("Niche configuration is incomplete.")

    script = data["script_rules"]
    # Legacy word/scene count fields are optional, not production limits.

    if not isinstance(data["topic_categories"], list):
        raise ValueError("Niche topic_categories must be a list.")

    return data


def get_job_niche(job):
    snapshot = job.get("niche_config_snapshot")
    if isinstance(snapshot, dict) and snapshot:
        return copy.deepcopy(snapshot)

    raise ValueError(
        "Job has no saved niche configuration; refusing to use a default niche."
    )


def disclosure_required(job):
    niche = get_job_niche(job)
    return bool(
        niche.get("metadata_rules", {}).get(
            "fiction_disclosure_required", False
        )
    )


def validate_metadata_disclosure(metadata, job):
    required = disclosure_required(job)
    recorded = metadata.get("disclosure_required")

    # Old metadata packages did not record this policy flag.
    if recorded is None:
        recorded = True

    if required and (not recorded or not metadata.get("fiction_disclosure")):
        raise ValueError("This niche requires fiction disclosure in metadata.")

    if not required and recorded and not metadata.get("fiction_disclosure"):
        raise ValueError("Metadata disclosure flags are inconsistent.")

    expected_id = get_job_niche(job).get("niche_id")
    actual_id = metadata.get("niche_id")
    if actual_id and actual_id != expected_id:
        raise ValueError("Metadata niche does not match the job snapshot.")

    return True


def resolve_production_mode(job):
    """Resolve the frozen Admin visual mode; never guess for Creator jobs."""
    if not isinstance(job, dict):
        raise PermissionError("Production job data is missing.")
    mode = job.get("production_mode_snapshot")
    if mode is None:
        if job.get("creator_id") is not None:
            raise PermissionError("Creator job has no locked Admin production mode.")
        mode = CF
    try:
        return normalize_production_mode(mode)
    except ValueError as exc:
        raise PermissionError("Admin production mode must be Cf, An or Ag.") from exc
