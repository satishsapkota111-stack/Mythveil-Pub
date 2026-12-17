import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from pipeline.niche_config import load_niche_config, youtube_shorts_job_fields

ROOT = Path(__file__).resolve().parents[1]
JOBS = ROOT / "jobs"

STAGES = (
    "script",
    "images",
    "audio_captions",
    "render",
    "video_review",
    "private_upload",
    "public_release",
)

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def safe_id(value):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{3,64}", value):
        raise ValueError("Invalid job ID.")
    return value

def job_dir(job_id):
    return JOBS / safe_id(job_id)

def atomic_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=".state_", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp_name, path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise

def create_job(title, niche, content_type, premise, niche_config_path=None, creator_id=None):
    title = " ".join(title.split()).strip()
    premise = " ".join(premise.split()).strip()
    if not title or not premise:
        raise ValueError("Title and premise are required.")

    niche_config = load_niche_config(niche_config_path)
    allowed_types = niche_config.get(
        "trend_rules", {}
    ).get("idea_types", niche_config.get("content_types", []))

    if content_type not in allowed_types:
        raise ValueError(
            "Invalid content type for this niche. Allowed: "
            + ", ".join(allowed_types)
        )

    niche = str(niche or niche_config["display_name"]).strip()
    labels = niche_config.get("script_rules", {}).get("content_type_labels", {})
    fiction_label = labels.get(content_type, content_type)
    # New jobs use a soft planning hint and story-driven 90-180s range.
    duration_fields = youtube_shorts_job_fields()
    target_duration = int(duration_fields["target_duration_seconds"])
    niche_config.setdefault("script_rules", {})["target_duration_seconds"] = target_duration

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    job_id = f"mv_{stamp}"
    folder = job_dir(job_id)
    folder.mkdir(parents=True, exist_ok=False)

    for name in ("script", "images", "audio", "render", "final", "reports"):
        (folder / name).mkdir()

    data = {
        **duration_fields,
        "schema_version": 1,
        "job_id": job_id,
        "creator_id": creator_id,
        "title": title[:100],
        "niche": niche,
        "niche_id": niche_config["niche_id"],
        "niche_config_snapshot": niche_config,
        "content_type": content_type,
        "premise": premise[:1200],
        "fiction_label": fiction_label,
        "target_duration_seconds": target_duration,
        "created_at": now(),
        "updated_at": now(),
        "overall_status": "story_pending_approval",
        "stages": {
            stage: {"status": "waiting"}
            for stage in STAGES
        },
        "approvals": {
            "idea": False,
            "finished_video": False,
            "private_upload": False,
            "public_release": False
        },
        "outputs": {},
        "failure": None
    }
    atomic_json(folder / "job.json", data)
    return data

def load_job(job_id):
    path = job_dir(job_id) / "job.json"
    if not path.is_file():
        raise FileNotFoundError(f"Job not found: {job_id}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("schema_version") != 1 or data.get("job_id") != job_id:
        raise ValueError("Job manifest validation failed.")
    return data

def save_job(data):
    data["updated_at"] = now()
    atomic_json(job_dir(data["job_id"]) / "job.json", data)

def set_stage(job_id, stage, status, detail=None):
    if stage not in STAGES:
        raise ValueError("Unknown pipeline stage.")
    if status not in ("waiting", "running", "complete", "failed", "approved"):
        raise ValueError("Invalid stage status.")
    data = load_job(job_id)
    data["stages"][stage] = {
        "status": status,
        "updated_at": now(),
        "detail": str(detail)[:500] if detail else None
    }
    save_job(data)
    return data

def fail_job(job_id, stage, reason):
    data = load_job(job_id)
    detail = str(reason)[:1000]
    data["stages"][stage] = {
        "status": "failed",
        "updated_at": now(),
        "detail": detail[:500]
    }
    data["failure"] = {
        "stage": stage,
        "reason": detail,
        "recorded_at": now()
    }
    if stage == "script":
        # A script-stage failure is recoverable: retain the job, source idea
        # and diagnostics instead of terminally failing the whole job.
        data["overall_status"] = "retryable"
        data["retryable_error"] = detail
        data["recovery_state"] = "script_generation_retryable"
        data["recovery_note"] = (
            "Retry complete script generation or repair the existing supplied script "
            "in this same job; do not create a duplicate job."
        )
    else:
        data["overall_status"] = "failed"
    save_job(data)
    return data


def cancel_job(job_id, reason="Creator discarded the final video.", cancelled_by="creator"):
    data = load_job(job_id)

    stages = data.get("stages", {})
    if stages.get("private_upload", {}).get("status") == "complete":
        raise PermissionError("A privately uploaded job cannot be discarded.")
    if stages.get("public_release", {}).get("status") == "complete":
        raise PermissionError("A publicly released job cannot be discarded.")

    data["overall_status"] = "cancelled"
    data["cancelled"] = {
        "reason": str(reason)[:500],
        "cancelled_by": str(cancelled_by)[:100],
        "cancelled_at": now(),
    }
    save_job(data)
    return data
