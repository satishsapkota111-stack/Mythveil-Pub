from datetime import datetime, timezone

from pipeline.state import load_job, save_job


APPROVAL_KEYS = {
    "idea",
    "finished_video",
    "private_upload",
    "public_release",
}


def _approved(approvals, key):
    value = approvals.get(key, False)
    return value.get("approved") is True if isinstance(value, dict) else value is True


def approve(job_id, action, approved_by="user"):
    if action not in APPROVAL_KEYS:
        raise ValueError("Unknown approval action")

    job = load_job(job_id)
    approvals = job.setdefault("approvals", {})
    stages = job.get("stages", {})

    if action == "finished_video":
        from pipeline.delivery import select_final_video
        try:
            select_final_video(job_id)
        except (FileNotFoundError, OSError, ValueError) as exc:
            raise PermissionError("Cannot approve: a valid final MP4 was not identified") from exc
        if stages.get("video_review", {}).get("status") != "complete":
            raise PermissionError("Cannot approve: video review is not complete")

    elif action == "private_upload":
        if not _approved(approvals, "finished_video"):
            raise PermissionError("Finished video approval is required first")

    elif action == "public_release":
        outputs = job.get("outputs", {})
        if not _approved(approvals, "finished_video"):
            raise PermissionError("Finished-video approval is required first")
        if not _approved(approvals, "private_upload"):
            raise PermissionError("Private upload approval is required first")
        if stages.get("private_upload", {}).get("status") != "complete":
            raise PermissionError("Cannot approve public release: private upload is not confirmed complete")
        if not outputs.get("youtube_video_id") or outputs.get("youtube_privacy_status") != "private":
            raise PermissionError("Cannot approve public release: a verified private YouTube video is required")
        if outputs.get("youtube_public_confirmed_at"):
            raise PermissionError("Public release is already recorded; check YouTube status instead")
        if _approved(approvals, "public_release"):
            raise PermissionError("Public release was already approved; check YouTube status instead")

    approvals[action] = {
        "approved": True,
        "approved_by": approved_by,
        "approved_at": datetime.now(timezone.utc).isoformat(),
    }

    if action == "idea":
        job["overall_status"] = "idea_approved"

    save_job(job)
    return approvals[action]


def revoke(job_id, action):
    if action not in APPROVAL_KEYS:
        raise ValueError("Unknown approval action")

    job = load_job(job_id)
    approvals = job.setdefault("approvals", {})

    order = ("idea", "finished_video", "private_upload", "public_release")
    index = order.index(action)

    for key in order[index:]:
        approvals[key] = {
            "approved": False,
            "revoked_at": datetime.now(timezone.utc).isoformat(),
        }

    save_job(job)
    return approvals[action]


def is_approved(job_id, action):
    if action not in APPROVAL_KEYS:
        raise ValueError("Unknown approval action")
    job = load_job(job_id)
    return _approved(job.get("approvals", {}), action)


def _safe_job_scoped_recovery(job):
    """Allow only a retained, approved render-stage retry with no final video."""
    if not isinstance(job, dict):
        return False
    overall_status = job.get("overall_status")
    recovery_state = job.get("recovery_state")
    if overall_status not in {"production_failed_retained", "production_recovering"}:
        return False
    if recovery_state not in {
        "production_failed_retained", "awaiting_renderer_install",
        "production_recovery_running",
    }:
        return False
    if recovery_state == "production_recovery_running":
        if overall_status != "production_recovering":
            return False
        try:
            if int(job.get("production_recovery_attempts", 0) or 0) < 1:
                return False
        except (TypeError, ValueError):
            return False
    stages = job.get("stages") or {}
    if not isinstance(stages, dict):
        return False
    if (stages.get("script") or {}).get("status") != "complete":
        return False
    if (stages.get("render") or {}).get("status") != "failed":
        return False
    if (stages.get("video_review") or {}).get("status") != "waiting":
        return False
    if (stages.get("private_upload") or {}).get("status") != "waiting":
        return False
    if (stages.get("public_release") or {}).get("status") != "waiting":
        return False
    outputs = job.get("outputs") or {}
    if any(outputs.get(key) for key in ("video", "telegram_video", "master_video", "final_video")):
        return False
    return True


def require_creator_incident_clear(job, control_db=None, allow_job_scoped_recovery=False):
    """Block Creator-wide/other-job incidents; permit only a validated exact-job retry."""
    creator_id = job.get("creator_id") if isinstance(job, dict) else None
    if not creator_id:
        return True
    job_id = job.get("job_id") if isinstance(job, dict) else None
    allow_exact_job_recovery = bool(allow_job_scoped_recovery and _safe_job_scoped_recovery(job))
    import sqlite3
    from pathlib import Path
    db_path = Path(control_db) if control_db else (Path.home() / "Mythveil" / "multibot" / "control.db")
    if not db_path.is_file():
        raise PermissionError("Creator incident status cannot be verified; production is blocked.")
    try:
        uri = "file:" + str(db_path.resolve()) + "?mode=ro"
        with sqlite3.connect(uri, uri=True, timeout=5) as db:
            columns = {row[1] for row in db.execute("PRAGMA table_info(support_incidents)")}
            if "blocks_creator" not in columns:
                sql = "SELECT COUNT(*) FROM support_incidents WHERE creator_id=? AND status='open' AND owner_resumed_at IS NULL"
                args = (creator_id,)
            elif job_id and allow_exact_job_recovery:
                sql = """SELECT COUNT(*) FROM support_incidents
                         WHERE creator_id=? AND status='open' AND owner_resumed_at IS NULL
                           AND (blocks_creator=1 OR (job_id IS NOT NULL AND job_id<>?))"""
                args = (creator_id, job_id)
            elif job_id:
                sql = """SELECT COUNT(*) FROM support_incidents
                         WHERE creator_id=? AND status='open' AND owner_resumed_at IS NULL
                           AND (blocks_creator=1 OR job_id=?)"""
                args = (creator_id, job_id)
            else:
                sql = """SELECT COUNT(*) FROM support_incidents
                         WHERE creator_id=? AND status='open' AND owner_resumed_at IS NULL
                           AND blocks_creator=1"""
                args = (creator_id,)
            row = db.execute(sql, args).fetchone()
    except (sqlite3.Error, OSError) as exc:
        raise PermissionError("Creator incident status cannot be verified; production is blocked.") from exc
    if not row or int(row[0]) > 0:
        raise PermissionError("Production is paused by a Creator-wide incident or an incident attached to this job.")
    return True

def require_approval(job_id, action, allow_job_scoped_recovery=False):
    if action not in APPROVAL_KEYS:
        raise ValueError("Unknown approval action")
    job = load_job(job_id)
    require_creator_incident_clear(
        job, allow_job_scoped_recovery=allow_job_scoped_recovery
    )
    if not _approved(job.get("approvals", {}), action):
        raise PermissionError(f"Approval required: {action}")
