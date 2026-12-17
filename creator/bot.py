import fcntl
import asyncio
import subprocess
import sys
import os
import re
import sqlite3
import json
import hashlib
import uuid
import time
from pathlib import Path
from datetime import datetime, timezone
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, InputFile
from telegram.ext import (
    CallbackQueryHandler,
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    filters,
    TypeHandler,
    ApplicationHandlerStop,
)

ENGINE_ROOT = str(Path.home() / "Mythveil" / "engine")
if ENGINE_ROOT not in sys.path:
    sys.path.insert(0, ENGINE_ROOT)
from production_modes import CF, AN, AG, normalize_production_mode
from pipeline.workflow_routing import creator_storage_root, video_provider_label
from pipeline.creator_media_store import validate_creator_private_chat, record_creator_delivery

CREATOR_ID = os.environ.get("MYTHVEIL_CREATOR_ID", "").strip()
if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", CREATOR_ID):
    raise ValueError("MYTHVEIL_CREATOR_ID must be explicitly set by the Creator Supervisor; refusing an unsafe default identity.")

def trend_candidates_path():
    import hashlib
    creator_key = hashlib.sha256(
        CREATOR_ID.encode("utf-8")
    ).hexdigest()[:12]
    return os.path.join(INBOX, "trend_candidates_" + creator_key + ".json")


def topic_history_path():
    creator_key = hashlib.sha256(
        CREATOR_ID.encode("utf-8")
    ).hexdigest()[:12]
    return Path(INBOX) / ("topic_history_" + creator_key + ".json")


def topic_text_normalise(value):
    return re.sub(r"[^a-z0-9]+", " ", str(value or "").casefold()).strip()


def topic_content_words(value):
    ignored = {
        "about", "after", "again", "also", "among", "and", "are",
        "because", "before", "being", "between", "could", "does",
        "each", "from", "have", "into", "its", "just", "more",
        "most", "other", "over", "same", "some", "such", "than",
        "that", "their", "them", "then", "there", "these", "they",
        "this", "through", "under", "very", "when", "where", "which",
        "while", "with", "would", "your", "will", "were", "what",
        "who", "why", "how", "the", "for", "not", "but", "you",
        "his", "her", "she", "him", "our", "out", "one", "two",
        "can", "may", "might", "must", "was", "has", "had", "its",
        "all", "any", "into", "onto", "once", "only", "story",
        "fiction", "fictional"
    }
    return {
        word for word in topic_text_normalise(value).split()
        if len(word) > 2 and word not in ignored
    }


def topic_is_duplicate(candidate, history):
    from difflib import SequenceMatcher

    title = topic_text_normalise(candidate.get("title"))
    premise = topic_text_normalise(candidate.get("premise"))
    niche = topic_text_normalise(
        candidate.get("niche") or candidate.get("area")
    )
    if not title:
        return True

    words = topic_content_words(premise)

    for old in history:
        if not isinstance(old, dict):
            continue

        old_niche = topic_text_normalise(
            old.get("niche") or old.get("area")
        )
        if niche and old_niche and niche != old_niche:
            continue

        old_title = topic_text_normalise(old.get("title"))
        old_premise = topic_text_normalise(old.get("premise"))

        if title == old_title:
            return True

        if old_title and SequenceMatcher(
            None, title, old_title
        ).ratio() >= 0.90:
            return True

        if premise and old_premise:
            if SequenceMatcher(
                None, premise, old_premise
            ).ratio() >= 0.82:
                return True

            old_words = topic_content_words(old_premise)
            if len(words) >= 6 and len(old_words) >= 6:
                union = words | old_words
                overlap = words & old_words
                if union and len(overlap) >= 6 and (
                    len(overlap) / len(union)
                ) >= 0.68:
                    return True

    return False


def save_topic_history(records):
    path = topic_history_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            current = load_topic_history()
            merged = list(current)
            seen = {
                (topic_text_normalise(item.get("title")),
                 topic_text_normalise(item.get("premise")))
                for item in current if isinstance(item, dict)
            }
            for item in records:
                if not isinstance(item, dict):
                    continue
                key = (
                    topic_text_normalise(item.get("title")),
                    topic_text_normalise(item.get("premise")),
                )
                if not key[0] or key in seen:
                    continue
                seen.add(key)
                merged.append(item)
            temporary = path.with_suffix(path.suffix + ".tmp")
            temporary.write_text(
                json.dumps(merged[-1200:], ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8"
            )
            temporary.replace(path)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def add_topic_history_record(records, item, status="shown"):
    if not isinstance(item, dict):
        return
    title = str(item.get("title") or "").strip()
    if not title:
        return
    url = str(item.get("url") or "")
    if url and any(
        isinstance(old, dict) and old.get("url") == url
        for old in records
    ):
        return

    records.append({
        "creator_id": CREATOR_ID,
        "title": title[:300],
        "niche": str(item.get("niche") or item.get("area") or "")[:120],
        "area": str(item.get("area") or item.get("niche") or "")[:120],
        "premise": str(item.get("premise") or "")[:5000],
        "url": url[:1000],
        "status": status,
        "workflow": "trends",
        "recorded_at": datetime.now().isoformat(timespec="seconds"),
    })


def load_topic_history():
    path = topic_history_path()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return [
                item for item in data
                if isinstance(item, dict)
                and item.get("creator_id") == CREATOR_ID
            ]
    except (OSError, ValueError):
        pass
    return []

SHARED_CREATOR_INBOX = str(
    Path.home() / "Mythveil" / "creator" / "inbox"
)
if SHARED_CREATOR_INBOX not in sys.path:
    sys.path.insert(0, SHARED_CREATOR_INBOX)
MULTIBOT_ROOT = str(Path.home() / "Mythveil" / "multibot")
sys.path.insert(0, MULTIBOT_ROOT)

import bridge as multibot_bridge
from telegram_runtime import background_handler
from idea_delivery import create_batch, pending_batches, mark_delivered, save_batch, load_batch, get_idea


async def standalone_quota_heartbeat(job_id, creator_id):
    """Keep the Supervisor informed while a Creator job task is genuinely alive."""
    while True:
        await asyncio.sleep(60)
        try:
            alive = await asyncio.to_thread(
                multibot_bridge.heartbeat_standalone_quota_activity,
                job_id, creator_id
            )
            if not alive:
                return
        except Exception as heartbeat_error:
            print(
                "Standalone quota heartbeat failed:",
                type(heartbeat_error).__name__, str(heartbeat_error)[:160],
                flush=True
            )

async def tracked_creator_to_thread(phase, function, *args, **kwargs):
    """Keep long-running work visible to the Supervisor until it ends."""
    activity_id = multibot_bridge.begin_creator_runtime_activity(CREATOR_ID, phase)

    async def heartbeat():
        while True:
            await asyncio.sleep(60)
            try:
                await asyncio.to_thread(
                    multibot_bridge.heartbeat_creator_runtime_activity,
                    activity_id, CREATOR_ID
                )
            except Exception as heartbeat_error:
                print("Creator work heartbeat failed:", type(heartbeat_error).__name__,
                      str(heartbeat_error)[:160], flush=True)

    heartbeat_task = asyncio.create_task(heartbeat())
    try:
        return await asyncio.to_thread(function, *args, **kwargs)
    finally:
        heartbeat_task.cancel()
        try:
            await heartbeat_task
        except asyncio.CancelledError:
            pass
        multibot_bridge.end_creator_runtime_activity(activity_id, CREATOR_ID)
async def _creator_queue_status_monitor(bot, chat_id, job_id, phase, message, pipeline_kind="standard"):
    """Keep one Telegram message synchronized with this job's real FIFO position."""
    from model_queue import queue_status_for_job
    from pipeline.state import load_job
    last_text = None
    while True:
        try:
            queue = await asyncio.to_thread(queue_status_for_job, job_id)
            if pipeline_kind == "how":
                from pipeline import how_pipeline
                job = await asyncio.to_thread(how_pipeline.load_job, job_id)
            elif pipeline_kind == "whatif":
                from pipeline import whatif_pipeline
                job = await asyncio.to_thread(whatif_pipeline.load_job, job_id)
            elif pipeline_kind == "why":
                from pipeline import why_pipeline
                job = await asyncio.to_thread(why_pipeline.load_job, job_id)
            else:
                job = await asyncio.to_thread(load_job, job_id)
            if queue is None:
                def adopt_unambiguous_legacy_ticket():
                    db_path = Path.home() / "Mythveil" / "engine" / "model_queue.sqlite3"
                    if not db_path.is_file():
                        return None
                    with sqlite3.connect(str(db_path), timeout=3) as db:
                        columns = {row[1] for row in db.execute("PRAGMA table_info(model_queue)")}
                        if "job_id" not in columns:
                            return None
                        rows = db.execute(
                            "SELECT queue_id FROM model_queue WHERE owner_pid=? AND job_id IS NULL ORDER BY queue_id",
                            (os.getpid(),)
                        ).fetchall()
                        if len(rows) != 1:
                            return None
                        db.execute(
                            "UPDATE model_queue SET job_id=? WHERE queue_id=? AND job_id IS NULL",
                            (job_id, rows[0][0])
                        )
                        db.commit()
                    return queue_status_for_job(job_id)
                queue = await asyncio.to_thread(adopt_unambiguous_legacy_ticket)
            stages = job.get("stages") or {}
            script_status = (stages.get("script") or {}).get("status")
            render_status = (stages.get("render") or {}).get("status")
            if phase == "script" and script_status in ("complete", "awaiting_approval"):
                text = "SCRIPT READY — generated and sent for your approval.\nJob: " + job_id
            elif phase == "script" and script_status in ("failed", "cancelled"):
                text = "SCRIPT GENERATION STOPPED — your job and diagnostics are retained.\nJob: " + job_id
            elif phase == "production" and render_status == "complete":
                text = "VIDEO GENERATED — final review and delivery are being prepared.\nJob: " + job_id
            elif queue and queue.get("active"):
                text = ("SCRIPT GENERATION IS RUNNING NOW" if phase == "script"
                        else "YOUR VIDEO HAS THE PRODUCTION SLOT — GENERATION IS STARTING") + "\nJob: " + job_id
            elif queue:
                label = "script writer" if phase == "script" else "video production"
                text = f"QUEUE UPDATE — {label} position #{queue['position']} ({queue['ahead']} ahead).\nJob: {job_id}"
            else:
                label = "script writer" if phase == "script" else "video production"
                text = f"Registered; waiting for the {label} queue ticket.\nJob: {job_id}"
            if text != last_text:
                await bot.edit_message_text(chat_id=chat_id, message_id=message.message_id,
                                            text=text, disable_web_page_preview=True)
                last_text = text
            if phase == "script" and script_status in ("complete", "awaiting_approval", "failed", "cancelled"):
                return
            if phase == "production" and render_status == "complete":
                return
        except Exception as exc:
            print("Creator queue monitor error:", type(exc).__name__, str(exc)[:180], flush=True)
        await asyncio.sleep(8)


def _split_telegram_text(text, limit=3800):
    text = str(text or "").strip()
    if not text:
        raise ValueError("Empty script review.")
    chunks = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit + 1)
        if cut < limit // 2:
            cut = limit
        chunks.append(text[:cut].rstrip())
        text = text[cut:].lstrip()
    if text:
        chunks.append(text)
    return chunks


async def _deliver_creator_script_review(bot, workflow, job_id):
    if workflow == "standard":
        from pipeline.state import load_job, save_job, job_dir
        folder = job_dir(job_id)
    elif workflow in {"how", "whatif", "why"}:
        from pipeline import how_pipeline, whatif_pipeline, why_pipeline
        module = {"how": how_pipeline, "whatif": whatif_pipeline, "why": why_pipeline}[workflow]
        load_job, save_job = module.load_job, module.save_job
    else:
        raise ValueError("Unknown script-review workflow.")
    job = load_job(job_id)
    if job.get("creator_id") != CREATOR_ID:
        raise PermissionError("Wrong Creator.")
    expected = "complete" if workflow == "standard" else "awaiting_approval"
    if (job.get("stages") or {}).get("script", {}).get("status") != expected:
        raise PermissionError("Script is not ready for review.")
    if workflow == "standard":
        script = json.loads((folder / "script" / "script.json").read_text(encoding="utf-8"))
        provider = (job.get("outputs") or {}).get("script_provider") or "cloud writer"
        if isinstance(provider, dict):
            provider = provider.get("provider") or provider.get("model") or "cloud writer"
        review = ("COMPLETE STORY SCRIPT\n" + str(script.get("title") or job.get("title") or "Mythveil story")
                  + "\nProvider: " + str(provider) + "\n\n" + str(script.get("narration") or "")
                  + "\n\nReview the complete story before approving production.")
    else:
        review = module.script_review_text(job_id)
    prefix = "mscript" if workflow == "standard" else workflow + ":script"
    label = "Approve script — generate video" if workflow == "standard" else "Approve script"
    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton(label, callback_data=prefix + ":approve:" + job_id),
        InlineKeyboardButton("Reject", callback_data=prefix + ":reject:" + job_id)
    ]])
    chunks = _split_telegram_text(review)
    digest = hashlib.sha256(review.encode("utf-8")).hexdigest()
    outputs = job.setdefault("outputs", {})
    if outputs.get("script_review_delivery_status") == "sent" and outputs.get("script_review_content_sha256") == digest:
        return True
    with multibot_bridge.connect() as db:
        reservation = db.execute("SELECT creator_id,status FROM standalone_quota_usage WHERE job_id=?", (job_id,)).fetchone()
    if not reservation or reservation["creator_id"] != CREATOR_ID or reservation["status"] != "running":
        raise PermissionError("Script review needs an active quota reservation.")
    if outputs.get("script_review_content_sha256") != digest:
        outputs["script_review_parts_sent"] = 0
    outputs["script_review_content_sha256"] = digest
    outputs["script_review_delivery_status"] = "sending"
    outputs["script_review_delivery_started_at"] = datetime.now(timezone.utc).isoformat()
    outputs["script_review_delivery_error"] = ""
    save_job(job)
    try:
        chat_id = validate_creator_private_chat(CREATOR_ID, job.get("telegram_chat_id"))
        try:
            sent = int(outputs.get("script_review_parts_sent", 0) or 0)
        except (TypeError, ValueError):
            sent = 0
        if not 0 <= sent <= len(chunks):
            sent = 0
        from pipeline.creator_media_store import record_creator_message
        for index in range(sent, len(chunks)):
            message = await bot.send_message(
                chat_id=chat_id, text=chunks[index],
                reply_markup=keyboard if index == len(chunks) - 1 else None,
                disable_web_page_preview=True
            )
            record_creator_message(CREATOR_ID, job_id, "script_review", chat_id, message)
            job = load_job(job_id)
            outputs = job.setdefault("outputs", {})
            outputs["script_review_parts_sent"] = index + 1
            save_job(job)
        job = load_job(job_id)
        outputs = job.setdefault("outputs", {})
        outputs["script_review_delivery_status"] = "sent"
        outputs["script_review_delivered_at"] = datetime.now(timezone.utc).isoformat()
        job["recovery_state"] = "script_ready_for_creator_review"
        save_job(job)
        return True
    except Exception as exc:
        try:
            job = load_job(job_id)
            outputs = job.setdefault("outputs", {})
            outputs["script_review_delivery_status"] = "pending"
            outputs["script_review_delivery_error"] = type(exc).__name__ + ": " + str(exc)[:300]
            job["recovery_state"] = "script_review_delivery_pending"
            save_job(job)
        except Exception:
            pass
        raise

DEFAULT_BASE = str(creator_storage_root(CREATOR_ID, Path.home() / "Mythveil"))
BASE = os.path.abspath(os.path.expanduser(
    os.environ.get("MYTHVEIL_BASE", DEFAULT_BASE)
))
INBOX = os.path.join(BASE, "inbox")
TOKEN_FILE = os.path.abspath(os.path.expanduser(
    os.environ.get("MYTHVEIL_BOT_TOKEN_FILE", os.path.join(BASE, "bot_token.txt"))
))
sys.path.insert(0, INBOX)
MAX_SIZE = 1_000_000
ALLOWED = {".py", ".txt", ".md", ".json"}

PRODUCTION_LOCK = asyncio.Lock()
VIDEO_LOCK = asyncio.Lock()



def special_creator_mode_config(mode):
    """Read only Admin's per-Creator enablement flag for an independent special command."""
    if mode not in ("how", "whatif", "why"):
        return {"enabled": False}
    column = {"how": "how_enabled", "whatif": "whatif_enabled", "why": "why_enabled"}[mode]
    db_path = Path.home() / "Mythveil" / "multibot" / "control.db"
    try:
        with sqlite3.connect(str(db_path), timeout=5) as db:
            row = db.execute(
                "SELECT COALESCE(" + column + ",0) FROM creator_special_modes WHERE creator_id=?",
                (CREATOR_ID,)
            ).fetchone()
        return {"enabled": bool(row and row[0] == 1)}
    except Exception as exc:
        print("Special-mode access check failed closed:", mode, type(exc).__name__, str(exc)[:180], flush=True)
        return {"enabled": False}


def special_creator_mode_enabled(mode):
    return bool(special_creator_mode_config(mode)["enabled"])


def production_access_allowed():
    """Fail-closed production permission check against the Admin database."""
    db_path = Path.home() / "Mythveil" / "multibot" / "control.db"
    try:
        with sqlite3.connect(str(db_path), timeout=5) as db:
            db.row_factory = sqlite3.Row
            system = db.execute(
                "SELECT mode FROM system_state WHERE id=1"
            ).fetchone()
            creator = db.execute("""
                SELECT enabled, access_policy, production_authorized
                FROM creators WHERE creator_id=?
            """, (CREATOR_ID,)).fetchone()
            # The incident pause is a production invariant, not merely a
            # Telegram update-handler restriction. Missing DB/table/query
            # errors fail closed through the outer exception handler.
            open_incidents = db.execute("""
                SELECT COUNT(*) FROM support_incidents
                WHERE creator_id=? AND status='open' AND blocks_creator=1
            """, (CREATOR_ID,)).fetchone()[0]

        if not system or not creator or open_incidents:
            return False

        return (
            system["mode"] == "normal"
            and bool(creator["enabled"])
            and creator["access_policy"] != "disabled"
            and (
                creator["access_policy"] == "trusted"
                or bool(creator["production_authorized"])
            )
        )
    except Exception as exc:
        print(
            "Admin authorization check failed; production blocked:",
            str(exc)[:250]
        )
        return False


def creator_owner_id():
    try:
        with multibot_bridge.connect() as db:
            multibot_bridge.ensure_schema(db)
            row = db.execute(
                "SELECT requester_user_id FROM creators WHERE creator_id=?",
                (CREATOR_ID,)
            ).fetchone()
        return int(row["requester_user_id"]) if row and row["requester_user_id"] else None
    except Exception:
        return None


def allowed(update):
    user = update.effective_user
    chat = update.effective_chat
    owner_id = creator_owner_id()
    return bool(
        user is not None and chat is not None and chat.type == "private"
        and owner_id is not None and user.id == owner_id
        and chat.id == user.id
    )


def run_production_cli(cli_path, job_id, cwd):
    """Run the production CLI and preserve its real failure diagnostics."""
    result = subprocess.run(
        [sys.executable, str(cli_path), "produce-approved", str(job_id)],
        cwd=str(cwd), capture_output=True, text=True,
        timeout=10800, check=False, shell=False,
    )
    if result.returncode:
        stderr = str(result.stderr or "").strip()
        stdout = str(result.stdout or "").strip()
        detail = (
            "Production CLI exited with code " + str(result.returncode)
            + ". STDERR: " + (stderr[-1800:] if stderr else "(empty)")
            + ". STDOUT: " + (stdout[-700:] if stdout else "(empty)")
        )
        detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
        detail = re.sub(
            r"(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+",
            r"\1\2[REDACTED]", detail,
        )
        raise RuntimeError(detail)
    return result


def report_creator_problem(phase, summary, exc, job_id=None):
    """Record full diagnostics privately; job-linked failures stay job-scoped."""
    import traceback
    # This helper may run after an async task has saved an exception and left
    # its except block. format_exc() then reports only "NoneType: None".
    # Format the saved exception object so its original traceback is retained.
    detail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    if not detail.strip():
        detail = type(exc).__name__ + ": " + str(exc)
    if isinstance(exc, subprocess.CalledProcessError):
        # Keep the failing child process' final diagnostics inside the
        # support database's bounded 6 KB field. The root exception is at
        # the end of stderr; storing only the outer traceback hides it.
        child_stderr = str(exc.stderr or "")
        child_stdout = str(exc.stdout or "")
        detail = (
            "SUBPROCESS RETURN CODE: " + str(exc.returncode)
            + "\nSTDERR (tail):\n" + child_stderr[-4700:]
            + "\nSTDOUT (tail):\n" + child_stdout[-500:]
            + "\nPARENT TRACEBACK (tail):\n" + detail[-600:]
        )
    detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
    detail = re.sub(r"(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+",
                    r"\1\2[REDACTED]", detail)
    actionable = f"{summary} | phase={phase} | job={job_id or 'not-associated'} | error={type(exc).__name__}: {str(exc)[:350]}"
    return multibot_bridge.report_incident(
        CREATOR_ID, phase, actionable[:500],
        job_id=job_id, source="automatic",
        error_type=type(exc).__name__, error_detail=detail
    )


def creator_problem_message(phase, reason=None, guardian_attempted=False):
    """Return a short creator-safe status; never expose provider exceptions or raw diagnostics."""
    raw = str(reason or "").casefold()
    messages = []
    rate_limited = any(token in raw for token in (
        "http 429", "rate limit", "too many requests"
    ))
    invalid_script = any(token in raw for token in (
        "validation", "character_id", "needs beat", "narration_segment",
        "could not produce a valid result", "invalid character"
    ))
    if rate_limited:
        messages.append(
            "One or more writing services are temporarily rate-limited. The saved job can be retried."
        )
    if invalid_script:
        messages.append(
            "The writing services returned incomplete story data, so Mythveil rejected it before production."
        )
    if not messages and reason:
        messages.append(
            "The system could not complete this stage. Your saved work was retained for recovery."
        )
    phase_label = str(phase or "this step").replace("_", " ").strip().lower()
    detail_line = "\nWhat happened: " + " ".join(messages) if messages else ""
    recovery_line = (
        "I've checked whether this work can safely continue, but it needs a little more attention. "
        if guardian_attempted else
        "I've checked the issue, and I don't want to risk continuing until it is safe. "
    )
    return (
        f"I'm sorry — we've run into a problem during {phase_label}.{detail_line}\n"
        + recovery_line
        + "Your work is being kept safe. Please check /status for updates or send /support if you'd like help."
    )

async def creator_incident_guard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Pause production for open incidents while keeping support/status reachable."""
    if not allowed(update):
        return

    # A pause must never prevent the Creator from checking status, contacting
    # Admin, or reading the recovery instructions.
    message = update.effective_message
    command = ""
    if message and message.text:
        command = message.text.strip().split(maxsplit=1)[0].split("@", 1)[0].lower()
    if command in {"/start", "/help", "/status", "/support"}:
        return

    try:
        incident = multibot_bridge.get_open_incident(CREATOR_ID)
    except Exception as exc:
        # Fail closed: a temporary DB error must never let a protected action
        # through, and must not terminate Telegram polling.
        print("Creator incident state unavailable; interaction blocked:",
              CREATOR_ID, type(exc).__name__, str(exc)[:180], flush=True)
        message = (
            "Mythveil is temporarily paused while its Admin safety status is checked. "
            "Please try again shortly."
        )
        if update.callback_query:
            await update.callback_query.answer(message, show_alert=True)
        elif update.effective_message:
            await update.effective_message.reply_text(message)
        raise ApplicationHandlerStop
    if not incident:
        return
    message = (
        f"Mythveil production is paused for incident {incident['incident_id']} "
        f"({incident['phase']}). Admin has been notified. "
        "You can still use /status or /support. Production resumes as soon as "
        "Admin resolves all open incidents for this Creator."
    )
    if update.callback_query:
        await update.callback_query.answer(message, show_alert=True)
    elif update.effective_message:
        await update.effective_message.reply_text(message)
    raise ApplicationHandlerStop



def owns_job(job_id):
    """Fail closed unless the job or its quota reservation belongs to this creator."""
    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)
        from pipeline.state import load_job

        job = load_job(job_id)
        owner = job.get("creator_id")
        if owner:
            return owner == CREATOR_ID

        with multibot_bridge.connect() as db:
            row = db.execute(
                "SELECT creator_id FROM standalone_quota_usage WHERE job_id=?",
                (job_id,)
            ).fetchone()
        return bool(row and row["creator_id"] == CREATOR_ID)
    except Exception:
        return False


async def request_access_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    message = update.effective_message
    chat = update.effective_chat
    if user is None or message is None or chat is None:
        return
    if chat.type != "private" or chat.id != user.id:
        await message.reply_text(
            "Please send /request in this Creator Bot's private chat. "
            "Creator storage is linked to your individual Telegram account."
        )
        return
    try:
        result = multibot_bridge.submit_request(
            CREATOR_ID, user.id, chat.id
        )
        if result["state"] == "authorized":
            await message.reply_text(
                "You're all set — this Creator Bot is ready to use. Send /status whenever you'd like to check your available video allowance."
            )
        else:
            await message.reply_text(
                "Thank you. Your access request has been received, and we'll let you know when there's an update. You can check /status at any time."
            )
    except Exception as exc:
        await message.reply_text("Request could not be recorded: " + str(exc)[:250])


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text(
            "Welcome to Mythveil! This bot isn't linked to your Telegram account yet. "
            "Please send /request and we'll guide you through connecting it."
        )
        return

    chat = update.effective_chat
    if chat is not None:
        try:
            db_path = Path.home() / "Mythveil" / "multibot" / "control.db"
            with sqlite3.connect(str(db_path), timeout=5) as db:
                db.execute(
                    "UPDATE creators SET telegram_chat_id=? WHERE creator_id=?",
                    (str(chat.id), CREATOR_ID)
                )
            from pipeline.retention import reset_retention_notice_failures
            await asyncio.to_thread(
                reset_retention_notice_failures, CREATOR_ID, str(chat.id)
            )
        except Exception:
            pass

    await update.effective_message.reply_text(
        "Mythveil Creator Bot is online!\n"
        "/status - Check your access and quota\n"
        "/trends - Explore fresh story ideas\n"
        "/held - Review held ideas\n"
        "/help - Show available commands"
    )


async def status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text(
            "This bot is not linked to your Telegram account. Send /request first."
        )
        return
    try:
        info = multibot_bridge.creator_status(CREATOR_ID)
        quota = info["quota"]
        remaining = info["remaining"]
        quota_text = "Unlimited" if quota is None else f"{remaining} of {quota}"
        await update.effective_message.reply_text(
            "MYTHVEIL CREATOR STATUS\n"
            f"Access: {info['state']}\n"
            f"Videos remaining: {quota_text}\n"
            f"Completed/reserved jobs: {info['used']}\n"
            f"System mode: {info['mode']}"
        )
    except Exception as exc:
        await update.effective_message.reply_text(
            "Status check failed: " + str(exc)[:200]
        )


async def support_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text(
            "This bot is not linked to your Telegram account. Send /request first."
        )
        return
    message = " ".join(context.args).strip()
    if not message:
        await update.effective_message.reply_text(
            "Describe the issue in one message. Example: /support My upload is stuck."
        )
        return
    try:
        incident_id = multibot_bridge.report_incident(
            CREATOR_ID, "creator_report", message,
            source="creator_report", error_type="CreatorReport",
            error_detail=message
        )
        await update.effective_message.reply_text(
            "Thank you for letting us know. Your support request has been received.\n"
            "Please avoid repeating the same action while we check it.\n"
            f"Reference: {incident_id}"
        )
    except Exception as exc:
        await update.effective_message.reply_text(
            "Support report could not be submitted: " +
            type(exc).__name__ + ": " + str(exc)[:250]
        )


async def notify_creator_after_admin_resolution(application, item):
    """Notify the Creator after Admin resolves the exact incident."""
    phase = str(item.get("phase") or "")
    job_id = item.get("job_id")
    if phase in {"video_production", "guardian_video_production"} and job_id:
        return (
            f"Admin resolved the job-level incident for {job_id}. "
            "The original job and completed stages were retained for recovery. "
            "Other Creator work was not cancelled."
        )
    return "Admin resolved the issue. Your Creator access is available again."


async def creator_support_notification_loop(application):
    # Bot identity is verified once at startup and again against every DB claim.
    bot_id = application.bot_data.get("verified_creator_bot_id")
    if not bot_id:
        raise RuntimeError("Creator notification worker has no verified Telegram bot identity.")
    while True:
        try:
            items = multibot_bridge.claim_creator_support_notifications(
                CREATOR_ID, bot_id, limit=10
            )
            for item in items:
                try:
                    if item.get("creator_id") != CREATOR_ID:
                        raise RuntimeError("Notification Creator ID does not match this process.")
                    if str(item.get("telegram_bot_id")) != str(bot_id):
                        raise RuntimeError("Notification Telegram bot ID does not match this process.")
                    chat_id = item.get("chat_id")
                    if not chat_id:
                        raise RuntimeError("Creator chat destination is missing.")
                    owner_id = item.get("requester_user_id")
                    if owner_id and str(chat_id) != str(owner_id):
                        raise RuntimeError("Private chat destination does not match the registered Creator owner.")
                    # A new incident may have appeared after the queue claim. Never
                    # send a stale "resume" notice while this Creator is paused again.
                    active = multibot_bridge.get_open_incident(CREATOR_ID)
                    if active:
                        multibot_bridge.mark_creator_support_notification(
                            item["notification_id"], CREATOR_ID, bot_id,
                            "A newer incident is open; resume notice deferred."
                        )
                        continue
                    resolved_by = str(item.get("resolved_by") or "")
                    resolution_label = (
                        "GUARDIAN HANDLED INCIDENT"
                        if resolved_by.startswith("guardian:")
                        else "ADMIN RESOLVED INCIDENT"
                    )
                    await application.bot.send_message(
                        chat_id=int(chat_id),
                        text=(
                            f"{resolution_label} {item['incident_id']}\n"
                            "All current incidents are resolved. Guardian is checking the exact job and next safe action.\n"
                            f"What happened: {item.get('summary') or 'Production interruption'}\n"
                            f"Phase: {item['phase']}\n"
                            f"Job: {item.get('job_id') or 'Not supplied'}"
                        )
                    )
                    try:
                        recovery_message = await notify_creator_after_admin_resolution(
                            application, item
                        )
                    except Exception as recovery_error:
                        recovery_message = (
                            "Guardian could not resume the previous job. The new problem has been sent to Admin; "
                            "production remains paused until it is resolved. ("
                            + type(recovery_error).__name__ + ")"
                        )
                    await application.bot.send_message(
                        chat_id=int(chat_id), text=recovery_message[:3500]
                    )
                    if not multibot_bridge.mark_creator_support_notification(
                        item["notification_id"], CREATOR_ID, bot_id
                    ):
                        print(
                            "Creator resume notification sent but queue acknowledgement identity check failed:",
                            CREATOR_ID, bot_id, item.get("incident_id"), flush=True
                        )
                except Exception as exc:
                    acknowledged = multibot_bridge.mark_creator_support_notification(
                        item["notification_id"], CREATOR_ID, bot_id, str(exc)
                    )
                    print(
                        "Creator resume notification delivery failed:",
                        CREATOR_ID, bot_id, item.get("incident_id"),
                        "queue_ack=", acknowledged,
                        type(exc).__name__, str(exc)[:220], flush=True
                    )
        except Exception as exc:
            print("Creator support notification loop error:", CREATOR_ID, bot_id,
                  type(exc).__name__, str(exc)[:300], flush=True)
        await asyncio.sleep(5)


async def creator_update_health(update, context):
    """Record inbound Telegram activity independently from process liveness."""
    update_type = "callback" if update.callback_query else "message" if update.message else "other"
    try:
        await asyncio.to_thread(
            multibot_bridge.record_bot_health, "creator:" + CREATOR_ID,
            last_update_at=time.time(), last_update_type=update_type,
        )
    except Exception as exc:
        print("Creator update-health write failed:", type(exc).__name__, flush=True)


async def creator_runtime_health_loop(application):
    """Prove the event loop is ticking and Telegram API reachability is current."""
    last_probe = 0.0
    while True:
        now = time.time()
        try:
            updater = getattr(application, "updater", None)
            await asyncio.to_thread(
                multibot_bridge.record_bot_health, "creator:" + CREATOR_ID,
                event_loop_heartbeat_at=now,
                updater_running=bool(updater and updater.running),
            )
        except Exception as exc:
            print("Creator event-loop health write failed:", type(exc).__name__, flush=True)
        if now - last_probe >= 60:
            try:
                await asyncio.wait_for(application.bot.get_me(), timeout=20)
                probe_ok, probe_error = True, ""
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                probe_ok, probe_error = False, type(exc).__name__
            last_probe = time.time()
            try:
                await asyncio.to_thread(
                    multibot_bridge.record_bot_health, "creator:" + CREATOR_ID,
                    telegram_probe_at=last_probe,
                    telegram_probe_ok=probe_ok,
                    telegram_probe_error=probe_error,
                )
            except Exception as exc:
                print("Creator Telegram probe-health write failed:", type(exc).__name__, flush=True)
        await asyncio.sleep(15)


async def creator_post_init(application):
    # Verify the running token against the Creator registry before enabling
    # any notification worker. A wrong token/registry mapping fails closed.
    me = await application.bot.get_me()
    identity = multibot_bridge.get_creator_notification_identity(CREATOR_ID)
    if not identity or not identity.get("telegram_bot_id"):
        raise RuntimeError(
            "Creator registry has no Telegram bot ID for " + CREATOR_ID
        )
    try:
        registered_bot_id = int(identity["telegram_bot_id"])
    except (TypeError, ValueError):
        raise RuntimeError("Creator registry Telegram bot ID is invalid for " + CREATOR_ID)
    if int(me.id) != registered_bot_id:
        raise RuntimeError(
            "Creator token identity mismatch for " + CREATOR_ID +
            ": registry bot ID " + str(registered_bot_id) +
            ", token bot ID " + str(me.id) +
            "; refusing to start with cross-Creator identity."
        )
    application.bot_data["verified_creator_bot_id"] = int(me.id)
    print(
        "CREATOR BOT IDENTITY VERIFIED:",
        CREATOR_ID, "telegram_bot_id=", int(me.id), flush=True
    )
    application.bot_data["runtime_health_task"] = asyncio.create_task(
        creator_runtime_health_loop(application)
    )
    application.bot_data["support_notification_task"] = asyncio.create_task(
        creator_support_notification_loop(application)
    )
    application.bot_data["review_delivery_task"] = asyncio.create_task(
        creator_review_delivery_loop(application)
    )
    application.bot_data["script_recovery_task"] = asyncio.create_task(
        creator_script_recovery_loop(application)
    )
    application.bot_data["production_recovery_task"] = asyncio.create_task(
        creator_production_recovery_loop(application)
    )
    # How, What If and Why are supported Creator workflows; handlers are registered in main().


async def creator_post_shutdown(application):
    tasks = []
    for key in ("runtime_health_task", "support_notification_task", "review_delivery_task", "script_recovery_task", "production_recovery_task"):
        task = application.bot_data.pop(key, None)
        if task:
            task.cancel()
            tasks.append(task)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text(
            "This bot is not linked to your Telegram account yet. Send /request first."
        )
        return

    message = "\n".join([
        "MYTHVEIL CREATOR HELP",
        "",
        "GETTING STARTED",
        "/start - Open the bot",
        "/help - Show this guide",
        "/status - Check access and remaining quota",
        "/request - Request access",
        "/support YOUR ISSUE - Contact Admin",
        "",
        "STORY CREATION",
        "/trends - Discover fresh story ideas",
        "/held - View and manage saved ideas",
        "/script YOUR TOPIC - Generate a complete story script",
        "/how [TOPIC] - Discover How ideas or research a direct How topic",
        "/why [QUESTION] - Discover Why ideas or research an evidence-led cause question",
        "/whatif [PREMISE] - Discover What If scenarios or research a premise",
        "/whatifpending - Retry delivery of saved What If script reviews",
        "",
        "SCRIPT APPROVAL",
        "Review the script sent by the bot, then choose Approve script or Reject script.",
        "Approving starts video production. It does not publish the video.",
        "",
        "VIDEO DELIVERY",
        "/deliverpending - Retry delivery of completed videos",
        "/ytpending - Review private YouTube videos awaiting publication approval",
        "Public release always requires your approval.",
        "",
        "SAVED DRAFTS",
        "/save YOUR TEXT - Save a text draft",
        "/drafts - View saved drafts",
        "",
        "Need help? Send /support followed by your issue."
    ])
    await update.effective_message.reply_text(message)



async def list_files(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return

    try:
        names = sorted(os.listdir(INBOX))
        if not names:
            await update.message.reply_text("Inbox is empty.")
            return

        shown = names[:30]
        message = "Received files:\n" + "\n".join(shown)
        if len(names) > 30:
            message += f"\n...and {len(names) - 30} more."
        await update.message.reply_text(message)
    except Exception:
        await update.message.reply_text("Could not list inbox files.")


async def save_draft(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return

    text = " ".join(context.args).strip()
    if not text:
        await update.message.reply_text(
            "Usage: /save Your narration idea here"
        )
        return
    if len(text) > 4000:
        await update.message.reply_text(
            "Draft too long. Please keep it under 4000 characters."
        )
        return

    os.makedirs(os.path.join(BASE, "drafts"), exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    path = os.path.join(BASE, "drafts", "draft_" + stamp + ".txt")

    with open(path, "w", encoding="utf-8") as f:
        f.write(text + "\n")

    await update.message.reply_text(
        "Draft saved for review: " + os.path.basename(path)
    )


async def list_drafts(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return

    folder = os.path.join(BASE, "drafts")
    os.makedirs(folder, exist_ok=True)
    names = sorted(os.listdir(folder))

    if not names:
        await update.message.reply_text("No drafts yet.")
        return

    message = "Saved drafts:\n" + "\n".join(names[:30])
    if len(names) > 30:
        message += f"\n...and {len(names) - 30} more."
    await update.message.reply_text(message)


async def import_ready_script(update: Update, context: ContextTypes.DEFAULT_TYPE, path: str):
    """Import a complete schema-v1 script package as a review-only engine job."""
    message = update.effective_message
    job_id = None
    quota_reserved = False
    try:
        if not production_access_allowed():
            raise PermissionError("Production access is not currently authorized by Admin.")
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(payload, dict) or payload.get("schema_version") != 1:
            raise ValueError("Ready scripts must be a schema_version 1 JSON script package.")
        title, narration, scenes = payload.get("title"), payload.get("narration"), payload.get("scenes")
        if not isinstance(title, str) or not title.strip():
            raise ValueError("The script package needs a non-empty title.")
        if not isinstance(narration, str) or not narration.strip():
            raise ValueError("The script package needs complete narration.")
        if not isinstance(scenes, list) or not scenes:
            raise ValueError("The script package needs at least one structured visual scene.")

        engine_root = str(Path.home() / "Mythveil" / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)
        from pipeline.state import create_job, job_dir, save_job
        from pipeline.niche_config import build_creator_topic_config
        from production_modes import CF, AN, AG, normalize_production_mode
        from pipeline.production import validate_script
        from intelligence import _validate_illustrated_2d_script

        control_db = Path.home() / "Mythveil" / "multibot" / "control.db"
        with sqlite3.connect(str(control_db), timeout=10) as db:
            row = db.execute(
                "SELECT production_mode FROM creators WHERE creator_id=?",
                (CREATOR_ID,)
            ).fetchone()
        production_mode = normalize_production_mode(row[0]) if row else None
        if production_mode not in {CF, AN, AG}:
            raise PermissionError("Admin must assign this Creator to Cf, An or Ag production.")

        config = build_creator_topic_config(production_mode)
        # Ready scripts use the same shared story contract for every renderer.
        # Renderer-specific prompts and motion plans are created after approval.
        payload = _validate_illustrated_2d_script(payload, config, mode=production_mode)
        config_dir = Path.home() / "Mythveil" / "engine" / "config" / "niches" / "creator_generated"
        config_dir.mkdir(parents=True, exist_ok=True)
        creator_key = hashlib.sha256(CREATOR_ID.encode("utf-8")).hexdigest()[:12]
        config_file = config_dir / ("creator_ready_script_" + creator_key + "_shared.json")
        temp_config = config_file.with_suffix(".json.tmp")
        temp_config.write_text(json.dumps(config, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        temp_config.replace(config_file)

        job = create_job(
            title=title.strip()[:100],
            niche="Creator supplied ready script",
            content_type="Original Fiction",
            premise=narration.strip()[:1200],
            niche_config_path=str(config_file),
            creator_id=CREATOR_ID
        )
        job_id = job["job_id"]
        job["production_mode_snapshot"] = production_mode
        job["production_mode_locked_at"] = datetime.now(timezone.utc).isoformat()
        job["source_type"] = "creator_ready_script"
        job["topic_source"] = "creator_file"
        job["telegram_chat_id"] = message.chat_id
        save_job(job)
        # Uploading a ready script is an explicit Creator-submitted source.
        from pipeline.approvals import approve
        approve(job_id, "idea", approved_by="creator")

        script_path = job_dir(job_id) / "script" / "script.json"
        script_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        validated = await asyncio.to_thread(validate_script, job_id)

        multibot_root = str(Path.home() / "Mythveil" / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        from bridge import reserve_standalone_quota, set_standalone_quota_activity
        reserve_standalone_quota(CREATOR_ID, job_id)
        quota_reserved = True
        # The script is ready for review, not actively generating; keep the
        # Admin reservation but release its activity heartbeat.
        set_standalone_quota_activity(job_id, False, CREATOR_ID)

        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Approve script — generate video", callback_data="mscript:approve:" + job_id),
            InlineKeyboardButton("Reject script", callback_data="mscript:reject:" + job_id)
        ]])
        await message.reply_text(
            "READY SCRIPT IMPORTED — COMPLETE STORY REVIEW\n"
            + validated["title"] + "\nJob: " + job_id
            + "\nVisual mode: " + production_mode.upper()
            + "\nScenes: " + str(len(validated["scenes"]))
            + "\n\n" + validated["narration"][:2800]
            + "\n\nReview the imported script. No images, audio or video "
              "will start unless you explicitly approve it.",
            reply_markup=keyboard
        )
    except Exception as exc:
        if job_id:
            # Never delete a creator-supplied script after a job has been
            # created. Preserve its source package and diagnostics so the
            # same job can be repaired or its review delivery retried.
            try:
                from pipeline.state import load_job, save_job, job_dir
                retained = load_job(job_id)
                detail = type(exc).__name__ + ": " + str(exc)[:500]
                script_complete = (
                    retained.get("stages", {}).get("script", {}).get("status")
                    == "complete"
                )
                retained.setdefault("outputs", {})
                retained["outputs"]["script_import_error"] = detail
                retained["outputs"]["source_script_name"] = Path(path).name
                if script_complete and quota_reserved:
                    retained["overall_status"] = "retryable"
                    retained["outputs"]["script_review_delivery_status"] = "pending"
                    retained["outputs"]["script_review_delivery_error"] = detail
                    retained["recovery_state"] = "script_review_delivery_pending"
                    retained["recovery_note"] = (
                        "The supplied script passed validation and remains saved. "
                        "Retry quota-safe review delivery; do not regenerate or delete it."
                    )
                else:
                    if not script_complete:
                        retained.setdefault("stages", {}).setdefault("script", {})
                        retained["stages"]["script"].update({
                            "status": "failed",
                            "updated_at": datetime.now(timezone.utc).isoformat(),
                            "detail": detail,
                        })
                    retained["overall_status"] = "retryable"
                    retained["retryable_error"] = detail
                    retained["recovery_state"] = (
                        "script_quota_reservation_retryable"
                        if script_complete else "script_import_retryable"
                    )
                    retained["recovery_note"] = (
                        "Keep the original creator-supplied script and job ID. "
                        "Retry quota reservation or repair validation without creating a duplicate."
                    )
                save_job(retained)
            except Exception as state_error:
                print(
                    "Ready-script recovery state could not be saved:",
                    type(state_error).__name__, str(state_error)[:180],
                    flush=True
                )
            if quota_reserved:
                try:
                    from bridge import set_standalone_quota_activity
                    # A validated script waiting for review still owns its
                    # reservation; only its active-work heartbeat is stopped.
                    set_standalone_quota_activity(job_id, False, CREATOR_ID)
                except Exception as cleanup_error:
                    print(
                        "Ready-script quota activity cleanup failed:",
                        type(cleanup_error).__name__, str(cleanup_error)[:180],
                        flush=True
                    )
        await message.reply_text(
            "Ready-script import/review did not finish: " + type(exc).__name__ + ": "
            + str(exc)[:500]
            + ("\nThe original job and supplied script were preserved for recovery."
               if job_id else "\nNo job was created; correct the input and resend.")
            + "\nNo production was started."
        )


async def receive_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return

    doc = update.message.document
    name = os.path.basename(doc.file_name or "received.txt")
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", name)
    ext = os.path.splitext(name)[1].lower()

    if ext not in ALLOWED:
        await update.message.reply_text(
            "Rejected. Allowed file types: .py, .txt, .md, .json"
        )
        return

    if doc.file_size is None or doc.file_size > MAX_SIZE:
        await update.message.reply_text(
            "Rejected. Maximum file size is 1 MB."
        )
        return

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    target = os.path.join(INBOX, stamp + "_" + name)

    try:
        remote_file = await context.bot.get_file(doc.file_id)
        await remote_file.download_to_drive(custom_path=target)
        if not os.path.isfile(target) or os.path.getsize(target) > MAX_SIZE:
            raise ValueError("Downloaded file is missing or exceeds the 1 MB limit.")
        if ext == ".json":
            await import_ready_script(update, context, target)
        else:
            await update.message.reply_text(
                "File saved for review:\n"
                + os.path.basename(target)
                + "\nIt has NOT been executed. Only a schema-v1 JSON script package "
                  "can enter the ready-script video workflow."
            )
    except Exception:
        if os.path.exists(target):
            os.remove(target)
        await update.message.reply_text(
            "File reception failed. Check Termux and try again."
        )



async def remote_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    if len(context.args) != 1:
        await update.message.reply_text(
            "Usage: /cmd python, /cmd ffmpeg, /cmd storage, or /cmd inbox"
        )
        return

    import sys
    commands = {
        "python": [sys.executable, "--version"],
        "ffmpeg": ["ffmpeg", "-version"],
        "storage": ["df", "-h", os.path.expanduser("~")],
        "inbox": ["ls", "-lah", INBOX],
    }
    name = context.args[0].lower()
    if name not in commands:
        await update.message.reply_text(
            "Allowed commands: python, ffmpeg, storage, inbox"
        )
        return

    import subprocess
    try:
        result = await tracked_creator_to_thread(
            "creator_diagnostic", subprocess.run,
            commands[name], capture_output=True, text=True,
            timeout=15, shell=False
        )
        output = (result.stdout + "\n" + result.stderr).strip()
        if not output:
            output = "(No output)"
        await update.message.reply_text(output[:3900])
    except Exception as exc:
        await update.message.reply_text(
            "Command failed: " + type(exc).__name__ + ": " + str(exc)
        )













async def unknown(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    command = (message.text or "").split(maxsplit=1)[0].split("@", 1)[0].lower() if message else ""
    # Supported How/What If commands run in group 1; do not emit a
    # contradictory generic unknown-command reply from group 0.
    # Keep this exclusion aligned with tools/how_whatif_contract_tests.py.
    if command in {"/how", "/why", "/whatif", "/whatifpending"}:
        return
    if allowed(update):
        await update.message.reply_text(
            "Unknown command. Send /help for instructions."
        )



async def youtube_pending(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text("Not authorised.")
        return

    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)

        from pipeline.state import load_job
        from pipeline.delivery import get_youtube_upload_limit

        jobs_root = Path(engine_root) / "jobs"
        private_pending = []
        private_check_required = []
        upload_recovery_pending = []
        upload_recovery_waiting = []
        public_pending = []
        active_upload_limit = get_youtube_upload_limit(CREATOR_ID)

        def approved(value):
            if isinstance(value, dict):
                return value.get("approved") is True
            return value is True

        if jobs_root.is_dir():
            for manifest in jobs_root.glob("*/job.json"):
                job_id = manifest.parent.name
                try:
                    job = load_job(job_id)

                    # Strict Creator Bot isolation.
                    if job.get("creator_id") != CREATOR_ID:
                        continue

                    if job.get("overall_status") == "cancelled":
                        continue

                    stages = job.get("stages", {})
                    approvals = job.get("approvals", {})
                    outputs = job.get("outputs", {})

                    title = str(job.get("title") or job_id)
                    video_id = outputs.get("youtube_video_id")
                    privacy = outputs.get("youtube_privacy_status")
                    private_stage = stages.get("private_upload", {}).get("status")
                    public_confirmed = bool(
                        outputs.get("youtube_public_confirmed_at")
                    )

                    if video_id and privacy == "private":
                        if private_stage == "complete" and not public_confirmed:
                            public_pending.append({
                                "job_id": job_id,
                                "title": title,
                                "video_id": str(video_id),
                            })
                        continue

                    if video_id or privacy == "private":
                        continue

                    if stages.get("video_review", {}).get("status") != "complete":
                        continue

                    if not approved(approvals.get("finished_video")):
                        continue

                    if private_stage == "complete":
                        continue

                    final_dir = manifest.parent / "final"
                    if not final_dir.is_dir() or not any(
                        p.is_file() and p.suffix.lower() == ".mp4"
                        for p in final_dir.iterdir()
                    ):
                        continue

                    item = {
                        "job_id": job_id,
                        "title": title,
                    }

                    # An approved upload with no recorded YouTube ID may
                    # represent an interrupted/ambiguous upload. Never
                    # offer a blind retry from this listing.
                    if approved(approvals.get("private_upload")):
                        blocked = outputs.get("youtube_upload_blocked", {})
                        known_limit_failure = (
                            isinstance(blocked, dict)
                            and blocked.get("reason") == "uploadLimitExceeded"
                            and private_stage in {"blocked", "waiting"}
                        )
                        if known_limit_failure:
                            if active_upload_limit:
                                upload_recovery_waiting.append(item)
                            else:
                                upload_recovery_pending.append(item)
                        else:
                            private_check_required.append(item)
                    else:
                        private_pending.append(item)

                except Exception as exc:
                    print(
                        "Skipping unreadable YouTube job",
                        job_id,
                        type(exc).__name__
                    )

        private_pending.sort(
            key=lambda item: item["job_id"], reverse=True
        )
        private_check_required.sort(
            key=lambda item: item["job_id"], reverse=True
        )
        public_pending.sort(
            key=lambda item: item["job_id"], reverse=True
        )

        if not (
            private_pending or private_check_required
            or upload_recovery_pending or upload_recovery_waiting
            or public_pending
        ):
            await update.effective_message.reply_text(
                "No videos are currently waiting for private upload "
                "or public release."
            )
            return

        if private_pending:
            shown = private_pending[:15]
            await update.effective_message.reply_text(
                "PRIVATE UPLOAD PENDING "
                f"({len(private_pending)} pending)"
            )

            for item in shown:
                message = (
                    f"VIDEO: {item['title'][:180]}\n"
                    f"Job: {item['job_id']}\n\n"
                    "Approve a private YouTube upload for this video only."
                )
                keyboard = InlineKeyboardMarkup([[
                    InlineKeyboardButton(
                        "Approve private YouTube upload",
                        callback_data="mupload:approve:" + item["job_id"]
                    )
                ]])
                await update.effective_message.reply_text(
                    message,
                    reply_markup=keyboard
                )

            if len(private_pending) > len(shown):
                await update.effective_message.reply_text(
                    f"Showing {len(shown)} of "
                    f"{len(private_pending)} private uploads pending."
                )
        else:
            await update.effective_message.reply_text(
                "PRIVATE UPLOAD PENDING (0 pending)"
            )

        if private_check_required:
            shown = private_check_required[:15]
            await update.effective_message.reply_text(
                "PRIVATE UPLOAD CHECK REQUIRED "
                f"({len(private_check_required)} jobs)\n"
                "These jobs already have private-upload approval but no "
                "confirmed YouTube video ID. Check YouTube Studio before "
                "retrying. No upload button is provided here."
            )

            for item in shown:
                await update.effective_message.reply_text(
                    f"CHECK UPLOAD STATUS: {item['title'][:180]}\n"
                    f"Job: {item['job_id']}\n"
                    "Verify whether the video already exists in YouTube Studio."
                )

            if len(private_check_required) > len(shown):
                await update.effective_message.reply_text(
                    f"Showing {len(shown)} of "
                    f"{len(private_check_required)} jobs needing a status check."
                )

        if upload_recovery_waiting:
            await update.effective_message.reply_text(
                "PRIVATE UPLOAD RECOVERY PAUSED "
                f"({len(upload_recovery_waiting)} jobs)\n"
                "The account upload-limit lock is still active. No retry button is available."
            )
            for item in upload_recovery_waiting[:15]:
                await update.effective_message.reply_text(
                    f"WAITING FOR YOUTUBE ACCESS: {item['title'][:180]}\n"
                    f"Job: {item['job_id']}"
                )

        if upload_recovery_pending:
            await update.effective_message.reply_text(
                "PRIVATE UPLOAD RECOVERY READY "
                f"({len(upload_recovery_pending)} jobs)\n"
                "These jobs already have your private-upload approval and failed specifically "
                "because YouTube reported uploadLimitExceeded. Press only when YouTube Studio "
                "confirms uploads are available again."
            )
            for item in upload_recovery_pending[:15]:
                keyboard = InlineKeyboardMarkup([[
                    InlineKeyboardButton(
                        "Retry this private upload",
                        callback_data="mrecover:upload:" + item["job_id"]
                    )
                ]])
                await update.effective_message.reply_text(
                    f"VIDEO: {item['title'][:180]}\n"
                    f"Job: {item['job_id']}\n\n"
                    "This retries the previously approved private upload only. "
                    "It does not approve public release.",
                    reply_markup=keyboard
                )

        if public_pending:
            shown = public_pending[:15]
            await update.effective_message.reply_text(
                "PUBLIC RELEASE PENDING "
                f"({len(public_pending)} pending)"
            )

            for item in shown:
                message = (
                    f"PRIVATE VIDEO: {item['title'][:180]}\n"
                    f"Job: {item['job_id']}\n"
                    f"https://youtu.be/{item['video_id']}\n\n"
                    "Use the button below to approve public release "
                    "of this video only."
                )
                keyboard = InlineKeyboardMarkup([[
                    InlineKeyboardButton(
                        "Approve public release",
                        callback_data="mrelease:approve:" + item["job_id"]
                    )
                ]])
                await update.effective_message.reply_text(
                    message,
                    reply_markup=keyboard
                )

            if len(public_pending) > len(shown):
                await update.effective_message.reply_text(
                    f"Showing {len(shown)} of "
                    f"{len(public_pending)} public releases pending."
                )
        else:
            await update.effective_message.reply_text(
                "PUBLIC RELEASE PENDING (0 pending)"
            )

    except Exception as exc:
        await update.effective_message.reply_text(
            "Could not retrieve pending YouTube videos: "
            + type(exc).__name__ + ": " + str(exc)[:300]
        )

async def pending_scripts(update, context):
    if not allowed(update):
        return
    names = sorted(n for n in os.listdir(INBOX) if n.endswith(".py"))
    message = "Python scripts in inbox:\n" + ("\n".join(names[:30]) if names else "None found")
    await update.message.reply_text(message)

async def approve_script(update, context):
    if not allowed(update):
        return
    if len(context.args) != 1:
        await update.message.reply_text("Usage: /approve EXACT_FILENAME.py")
        return
    name = context.args[0]
    if os.path.basename(name) != name or not name.endswith(".py"):
        await update.message.reply_text("Use an exact .py filename.")
        return
    path = os.path.join(INBOX, name)
    if not os.path.isfile(path) or os.path.getsize(path) > 1000000:
        await update.message.reply_text("File not found or exceeds 1 MB.")
        return
    await update.message.reply_text("Running approved script: " + name)
    try:
        result = await tracked_creator_to_thread(
            "approved_local_script", subprocess.run,
            [sys.executable, "-I", path],
            cwd=BASE, capture_output=True, text=True, timeout=120, shell=False
        )
        report = (
            "Exit code: " + str(result.returncode) +
            "\nOUTPUT:\n" + (result.stdout[-1500:] or "(none)") +
            "\nERROR:\n" + (result.stderr[-1000:] or "(none)")
        )
    except Exception as exc:
        report = "Execution error: " + type(exc).__name__ + ": " + str(exc)
    await update.message.reply_text(report[:3900])




async def show_trends(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text("Not authorised."); return
    if not production_access_allowed():
        await update.effective_message.reply_text("Production access is disabled by Admin."); return
    status_message=await update.effective_message.reply_text("Checking saved idea deliveries first...")
    # Retry durable pending messages before starting another AI generation.
    try:
        pending=await asyncio.to_thread(pending_batches,INBOX,CREATOR_ID)
        if pending:
            await status_message.edit_text("Resuming your saved idea batch. No new AI call is being made.")
            await _deliver_saved_idea_batch(update,status_message,pending[0])
            return
    except Exception as exc:
        await status_message.edit_text("Saved idea recovery failed safely. No new AI call was made. Contact Admin.")
        print("Idea batch recovery failed:",type(exc).__name__,str(exc)[:400],flush=True); return

    output=trend_candidates_path(); output_path=Path(output); history=load_topic_history()
    if output_path.is_file():
        try:
            previous=json.loads(output_path.read_text(encoding="utf-8"))
            if previous.get("creator_id")==CREATOR_ID:
                for old in previous.get("topics",[]): add_topic_history_record(history,old,status="previously_suggested")
        except Exception: pass
    jobs_root=Path.home()/"Mythveil"/"engine"/"jobs"
    if jobs_root.is_dir():
        for manifest in jobs_root.glob("*/job.json"):
            try:
                job=json.loads(manifest.read_text(encoding="utf-8"))
                if job.get("creator_id")==CREATOR_ID:
                    add_topic_history_record(history,{"title":job.get("title"),"niche":job.get("niche"),
                        "premise":job.get("premise") or job.get("story_premise"),"url":job.get("source_idea_url")},status="already_job")
            except Exception: continue
    save_topic_history(history)
    shared_engine=str(Path.home()/"Mythveil"/"creator"/"inbox"/"trends_engine.py")
    command=[sys.executable,shared_engine,"--creator-id",CREATOR_ID,"--output",output,"--state-dir",INBOX]
    activity=None; heartbeat_task=None
    try:
        activity=multibot_bridge.begin_creator_runtime_activity(CREATOR_ID,"trend_discovery")
        async def heartbeat():
            while True:
                await asyncio.sleep(60)
                try: await asyncio.to_thread(multibot_bridge.heartbeat_creator_runtime_activity,activity,CREATOR_ID)
                except Exception as exc: print("Trend heartbeat:",type(exc).__name__,str(exc)[:150],flush=True)
        heartbeat_task=asyncio.create_task(heartbeat())
        await asyncio.to_thread(subprocess.run,command,capture_output=True,text=True,timeout=420,check=True)
        data=json.loads(output_path.read_text(encoding="utf-8"))
        if data.get("creator_id")!=CREATOR_ID: raise ValueError("Trend engine returned another Creator's data.")
        topics=data.get("topics",[]); niches=data.get("available_niches",[])
        if not isinstance(topics,list) or not isinstance(niches,list): raise ValueError("Invalid idea or niche output.")
        clean=[]
        for item in topics:
            if not isinstance(item,dict): continue
            niche=item.get("niche") or item.get("area"); premise=" ".join(str(item.get("premise") or "").split())
            if niche not in niches or not item.get("url") or not item.get("title") or not 45<=len(premise.split())<=75: continue
            if topic_is_duplicate(item,history) or topic_is_duplicate(item,clean): continue
            clean.append(item)
        if not 2<=len(clean)<=4:
            await status_message.edit_text("Generation did not return 2–4 fresh, valid ideas. No partial batch was saved."); return
        batch=await asyncio.to_thread(create_batch,INBOX,CREATOR_ID,clean)
        batch["available_niches"]=niches
        await asyncio.to_thread(save_batch,INBOX,CREATOR_ID,batch)
        output_path.write_text(json.dumps({"creator_id":CREATOR_ID,"batch_id":batch["batch_id"],
            "topics":batch["ideas"],"available_niches":niches},ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
        await _deliver_saved_idea_batch(update,status_message,batch)
    except Exception as exc:
        incident=None
        try: incident=report_creator_problem("trend_discovery","Creator trend discovery failed.",exc,job_id="trend_discovery")
        except Exception as ie: print("Trend incident queue failed:",type(ie).__name__,str(ie)[:180],flush=True)
        message=creator_problem_message("trend discovery") if incident else "Trend discovery failed; contact Admin. Saved ideas, if generated, remain available for retry."
        try: await status_message.edit_text(message)
        except Exception: await update.effective_message.reply_text(message)
    finally:
        if heartbeat_task:
            heartbeat_task.cancel()
            try: await heartbeat_task
            except asyncio.CancelledError: pass
        if activity:
            try: multibot_bridge.end_creator_runtime_activity(activity,CREATOR_ID)
            except Exception as exc: print("Trend lease release:",type(exc).__name__,str(exc)[:150],flush=True)


async def _deliver_saved_idea_batch(update,status_message,batch):
    total=len(batch.get("ideas",[]))
    try:
        await status_message.edit_text("MYTHVEIL — YOUR NEXT STORY IDEAS\nCreative themes: "+
            ", ".join(str(x) for x in batch.get("available_niches",[]))+
            "\n\nChoose, save or skip each idea. Saved batches keep their own buttons.")
    except Exception: pass
    for index,item in enumerate(batch.get("ideas",[]),1):
        if item.get("delivery_status")=="delivered": continue
        title=" ".join(str(item.get("title","Untitled")).split())[:140]
        niche=" ".join(str(item.get("niche") or item.get("area") or "Unspecified").split())[:120]
        premise=" ".join(str(item.get("premise","")).split())[:1800]
        lines=["STORY SUGGESTION "+str(index)+" OF "+str(total),"","Command: /trends","","Title: "+title,"","Creative theme: "+niche,"","One possible story direction:",premise]
        signal=" ".join(str(item.get("trend_signal","")).split())[:300]
        if signal: lines.extend(["","Trend reference: "+signal])
        idea_text="\n".join(lines)
        if len(idea_text)>3900: idea_text=idea_text[:3850]+"\n[Premise shortened to fit Telegram.]"
        batch_id=batch["batch_id"]; idea_id=item["idea_id"]
        keyboard=[[InlineKeyboardButton("Choose this idea",callback_data="tp:pass:"+batch_id+":"+idea_id),
                   InlineKeyboardButton("Save for later",callback_data="tp:hold:"+batch_id+":"+idea_id),
                   InlineKeyboardButton("Not for me",callback_data="tp:skip:"+batch_id+":"+idea_id)]]
        try:
            await update.effective_message.reply_text(idea_text,reply_markup=InlineKeyboardMarkup(keyboard))
        except Exception as exc:
            await status_message.edit_text("Some ideas could not be delivered. The batch is saved. Send /trends to retry only undelivered ideas; no new AI call is needed. ("+type(exc).__name__+")")
            return False
        await asyncio.to_thread(mark_delivered,INBOX,CREATOR_ID,batch,idea_id)
        history=load_topic_history(); add_topic_history_record(history,item,status="shown")
        await asyncio.to_thread(save_topic_history,history)
    await status_message.edit_text("All saved ideas have been delivered. Their buttons remain valid for this batch.")
    return True


async def refresh_trends(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not allowed(update):
        await query.answer("Not authorised.", show_alert=True)
        return
    await query.answer("Refreshing ideas...")
    await show_trends(update, context)

def save_production_requests(data):
    path = os.path.join(INBOX, "production_requests.json")
    temp = path + ".tmp"
    with open(temp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(temp, path)


def load_production_requests():
    path = os.path.join(INBOX, "production_requests.json")
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def queue_story_notice(script_filename, chat_id, notice_key, message):
    """Persist one notice per production event."""
    requests = load_production_requests()
    item = requests.get(script_filename)
    if item is None:
        raise RuntimeError("Cannot queue notice without a production request.")

    outbox = item.setdefault("story_notice_outbox", [])
    if any(x.get("key") == notice_key for x in outbox):
        return False

    now = datetime.now()
    outbox.append({
        "key": notice_key,
        "chat_id": chat_id,
        "text": message,
        "status": "pending",
        "attempts": 0,
        "next_attempt_at": now.isoformat(timespec="seconds"),
        "created_at": now.isoformat(timespec="seconds"),
    })
    requests[script_filename] = item
    save_production_requests(requests)
    return True


async def deliver_story_notices(application):
    """Retry pending notices after failures; acknowledge successful sends."""
    now = datetime.now()
    requests = load_production_requests()

    for script_filename, item in requests.items():
        for notice in item.get("story_notice_outbox", []):
            if notice.get("status") != "pending":
                continue

            try:
                due = datetime.fromisoformat(notice.get("next_attempt_at", ""))
            except (TypeError, ValueError):
                due = now

            if due > now:
                continue

            # Save the attempt before sending. A crash after Telegram accepts
            # the message but before acknowledgement may cause one duplicate.
            notice["attempts"] = int(notice.get("attempts", 0)) + 1
            notice["last_attempt_at"] = now.isoformat(timespec="seconds")
            notice["next_attempt_at"] = (
                now + __import__("datetime").timedelta(seconds=60)
            ).isoformat(timespec="seconds")
            requests[script_filename] = item
            save_production_requests(requests)

            try:
                await application.bot.send_message(
                    chat_id=notice["chat_id"],
                    text=notice["text"],
                )
            except Exception as exc:
                print("Story notice delivery failed; retry scheduled:", str(exc)[:300])
                return

            latest = load_production_requests()
            latest_item = latest.get(script_filename, {})
            for saved in latest_item.get("story_notice_outbox", []):
                if saved.get("key") == notice.get("key"):
                    saved["status"] = "sent"
                    saved["sent_at"] = datetime.now().isoformat(timespec="seconds")
                    if saved.get("key") == "final_failure":
                        latest_item["final_failure_notified_at"] = saved["sent_at"]
                    break
            latest[script_filename] = latest_item
            save_production_requests(latest)
            return




QUEUE_PATH = os.path.join(INBOX, "production_queue.json")
FAILED_PATH = os.path.join(INBOX, "failed_attempts.json")


def queue_read(path):
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except (OSError, ValueError):
        return []


def queue_write(path, data):
    temp = path + ".tmp"
    with open(temp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(temp, path)


def video_queue_position(queue):
    position = len(queue)
    active_path = os.path.join(INBOX, "video_generation_active.json")
    try:
        with open(active_path, encoding="utf-8") as f:
            active = json.load(f)
        if isinstance(active, dict) and active.get("script_filename"):
            position += 1
    except (OSError, ValueError):
        pass
    return position


def queue_add(title, chat_id):
    queue = queue_read(QUEUE_PATH)
    job_id = datetime.now().strftime("%Y%m%d%H%M%S%f")
    queue.append({
        "id": job_id,
        "title": title,
        "chat_id": chat_id,
        "attempts": 0,
        "status": "queued",
        "created_at": datetime.now().isoformat(timespec="seconds"),
    })
    queue_write(QUEUE_PATH, queue)
    return job_id


async def queue_notice(bot, chat_id, message):
    try:
        await bot.send_message(chat_id=chat_id, text=message)
    except Exception as exc:
        print("Queue notification failed:", str(exc)[:300])






def classify_video_failure(reason, timeout=False):
    """Only recognizable transient provider/network failures consume retries."""
    if timeout:
        return "temporary"
    value = str(reason or "").lower()
    transient_markers = (
        "429", "rate limit", "too many requests", "503", "502", "504",
        "temporarily unavailable", "service unavailable", "connection reset",
        "connection aborted", "timed out", "timeout", "temporary failure",
        "name or service not known", "network is unreachable", "dns",
        "server disconnected", "try again later", "internal server error",
        "bad gateway", "gateway timeout", "connection refused",
    )
    return "temporary" if any(marker in value for marker in transient_markers) else "structural"


def validate_mp4_output(video_path, minimum_size=1024):
    """Check for a non-trivial MP4 ISO-BMFF container and valid ftyp box."""
    try:
        if not os.path.isfile(video_path):
            return False, "Generated video file does not exist."
        size = os.path.getsize(video_path)
        if size < minimum_size:
            return False, f"Generated video is too small ({size} bytes)."
        with open(video_path, "rb") as video_file:
            header = video_file.read(16)
        if len(header) < 12 or header[4:8] != b"ftyp":
            return False, "Generated file does not have an MP4 ftyp container signature."
        box_size = int.from_bytes(header[0:4], "big")
        if box_size == 1:
            if len(header) < 16:
                return False, "Generated MP4 has an incomplete extended ftyp header."
            box_size = int.from_bytes(header[8:16], "big")
            if box_size < 16 or box_size > size:
                return False, "Generated MP4 has an invalid extended ftyp box size."
        elif box_size < 8 or box_size > size:
            return False, "Generated MP4 has an invalid ftyp box size."
        return True, "MP4 container signature and file size verified."
    except OSError as exc:
        return False, f"Could not inspect generated MP4: {exc}"


def update_generating_request(script_filename, updates):
    """Update only this request, using the latest saved dictionary."""
    requests = load_production_requests()
    item = requests.get(script_filename)

    if not item or item.get("status") != "generating":
        return None

    item.update(updates)
    save_production_requests(requests)
    return dict(item)





async def review_topic(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    await q.answer()

    try:
        parts = q.data.split(":")
        if len(parts) == 4:
            _, decision, batch_id, idea_id = parts
            batch = await asyncio.to_thread(load_batch, INBOX, CREATOR_ID, batch_id)
            topic = get_idea(batch, idea_id)
        else:
            # Legacy callback support for previously issued keyboards.
            _, decision, short_id = q.data.split(":", 2)
            candidates_path = Path(trend_candidates_path())
            data = json.loads(candidates_path.read_text(encoding="utf-8"))
            topic = next((x for x in data.get("topics", [])
                if hashlib.sha256(str(x.get("url", "")).encode("utf-8")).hexdigest()[:24] == short_id),None)
        if not topic:
            await q.message.reply_text("This idea is no longer available. Run /trends again.")
            return

        if decision == "skip":
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("No problem. This suggestion has been set aside.")
            return

        if decision == "hold":
            path = Path(INBOX) / "held_topics.json"
            records = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else []
            if not any(x.get("url") == topic["url"] for x in records if isinstance(x, dict)):
                records.append({**topic, "status": "held", "held_at": datetime.now().isoformat()})
                path.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("Saved for later. You can come back to this idea anytime.")
            return

        if decision != "pass":
            return
        if not production_access_allowed():
            await q.message.reply_text("Production access is disabled by Admin.")
            return

        engine_root = Path.home() / "Mythveil" / "engine"
        sys.path.insert(0, str(engine_root))
        from pipeline.state import create_job, load_job, save_job
        from pipeline.niche_config import DEFAULT_SHORTS_DURATION_SECONDS
        from intelligence import write_job_script

        # Re-check the Admin-assigned niche pool for either visual mode.
        sys.path.insert(0, INBOX)
        import trends_engine
        available = trends_engine.load_creator_areas(CREATOR_ID)
        niche = topic.get("niche") or topic.get("area")
        if niche not in available:
            raise ValueError("Idea niche is not available for this production mode.")

        # Read the production mode assigned to this creator by Admin.
        import sqlite3
        control_db = Path.home() / "Mythveil" / "multibot" / "control.db"
        with sqlite3.connect(str(control_db), timeout=10) as db:
            db.row_factory = sqlite3.Row
            mode_row = db.execute(
                "SELECT production_mode FROM creators WHERE creator_id=?",
                (CREATOR_ID,)
            ).fetchone()
        production_mode = normalize_production_mode(mode_row["production_mode"] if mode_row else None)

        safe_id = re.sub(r"[^a-z0-9]+", "_", niche.lower()).strip("_")[:48] or "assigned_niche"
        # Both modes use the niche assigned to this creator by Admin.
        config_dir = engine_root / "config" / "niches" / "creator_generated"
        config_dir.mkdir(parents=True, exist_ok=True)
        config_path = config_dir / (safe_id + "_shared.json")

        config = {
            "schema_version": 1,
            "niche_id": safe_id,
            "display_name": niche,
            "description": "Admin-assigned creator niche: " + niche,
            "topic_categories": [niche],
            "content_types": ["Niche Idea"],
            "trend_rules": {
                "ideas_per_trend": 2,
                "reject_unverifiable_real_event_claims": True
            },
            "script_rules": {
                "target_duration_seconds": DEFAULT_SHORTS_DURATION_SECONDS,
                "style": (
                    "Topic-led cinematic entertainment and explainers with a clear hook, "
                    "purposeful dialogue where it advances the story, and a satisfying answer "
                    "or resolution. Let tone, genre, pacing and visual mood follow the selected "
                    "topic; darkness, horror and mystery are optional, never defaults."
                ),
                "visual_style": (
                    "Describe only story-grounded settings, subjects, props, visible "
                    "actions, camera framing and mood. Renderer-specific Cf, An or Ag "
                    "instructions are added after the shared script has been approved."
                ),
                "truth_policy": "All invented stories must be clearly fictional. Never fabricate real events, submissions, sources or folklore claims.",
                "content_type_labels": {
                    "Niche Idea": "A complete story concept based on the assigned niche."
                }
            },
            "metadata_rules": {
                "brand": "Mythveil",
                "fiction_disclosure_required": True,
                "platforms": ["youtube", "tiktok", "instagram"],
                "hashtag_seed": ["Mythveil", "HorrorStories", "Mystery"],
                "youtube_category": "Entertainment",
                "youtube_tags": ["shorts", "cinematic storytelling"],
                "youtube_follow_text": "Subscribe to Mythveil for more dark stories.",
                "disclosure_text": {
                    "Niche Idea": "A fictional story based on the selected niche concept."
                },
                "platform_follow_text": {
                    "tiktok": "",
                    "instagram": "Follow @Mythveil for more dark stories."
                },
                "hashtags_excluded_when_disclosure_disabled": ["fiction", "fictional"]
            },
            "voice_rules": {
                "preferred_roles": ["adult_male", "adult_female", "boy_like", "girl_like"]
            }
        }
        config_path.write_text(json.dumps(config, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        # Prevent duplicate jobs by source idea URL.
        jobs_root = engine_root / "jobs"
        for manifest in jobs_root.glob("*/job.json"):
            try:
                existing = json.loads(manifest.read_text(encoding="utf-8"))
                if existing.get("creator_id") == CREATOR_ID and existing.get("source_idea_url") == topic["url"]:
                    await q.message.reply_text(
                        "This idea already has a standalone job: " + existing.get("job_id", "unknown")
                    )
                    return
            except Exception:
                continue

        created_job = create_job(
            title=topic["title"],
            niche=niche,
            content_type="Niche Idea",
            premise=topic["premise"],
            niche_config_path=str(config_path),
            creator_id=CREATOR_ID
        )
        job_id = created_job["job_id"]
        job = load_job(job_id)
        # Freeze the Admin assignment when this Trend idea becomes a job.
        job["production_mode_snapshot"] = production_mode
        job["production_mode_locked_at"] = datetime.now(timezone.utc).isoformat()
        job["source_idea_url"] = topic["url"]
        job["source_idea_id"] = topic.get("url", "").split("://")[-1]
        job["source_trend_signal"] = topic.get("trend_signal", "")
        job["source_trend_signal_url"] = topic.get("trend_signal_url", "")
        job["creator_id"] = CREATOR_ID
        job["telegram_chat_id"] = q.message.chat_id
        save_job(job)
        # Choosing this Trends suggestion is the explicit idea-approval action.
        # Persist it before any script-generation worker can start or recover it.
        from pipeline.approvals import approve
        approve(job_id, "idea", approved_by="creator")

        multibot_root = str(Path.home() / "Mythveil" / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        from bridge import reserve_standalone_quota, set_standalone_quota_status, set_standalone_quota_activity
        try:
            reserve_standalone_quota(CREATOR_ID, job_id)
        except Exception:
            import shutil
            shutil.rmtree(Path(jobs_root) / job_id, ignore_errors=True)
            raise

        try:
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("Standalone job created: " + job_id + "\nWriting the complete story script now. No images or video generation will start yet.")
        except Exception as notify_error:
            print("Trend idea reservation notice failed; continuing script generation:",
                  type(notify_error).__name__, str(notify_error)[:180], flush=True)

        async def write_script_task():
            heartbeat_task = asyncio.create_task(
                standalone_quota_heartbeat(job_id, CREATOR_ID)
            )
            queue_message = None
            queue_monitor = None
            try:
                queue_message = await context.bot.send_message(
                    chat_id=q.message.chat_id,
                    text="Script Lab queue registered. Checking the live writer position.\nJob: " + job_id
                )
                queue_monitor = asyncio.create_task(
                    _creator_queue_status_monitor(context.bot, q.message.chat_id, job_id, "script", queue_message)
                )
            except Exception as notify_error:
                print("Script queue notice unavailable; continuing generation:",
                      type(notify_error).__name__, str(notify_error)[:180], flush=True)
            from intelligence import CURRENT_QUEUE_JOB
            queue_token = CURRENT_QUEUE_JOB.set(job_id)
            try:
                script_path, provider = await asyncio.to_thread(write_job_script, job_id)
                from pipeline.production import validate_script
                script = await asyncio.to_thread(validate_script, job_id)
                set_standalone_quota_activity(job_id, False, CREATOR_ID)
                try:
                    await _deliver_creator_script_review(context.bot, "standard", job_id)
                except Exception as delivery_error:
                    print("Script Lab script is ready; Telegram review delivery remains pending:",
                          type(delivery_error).__name__, str(delivery_error)[:180], flush=True)
            except Exception as exc:
                try:
                    from pipeline.state import load_job, save_job
                    retry_job = load_job(job_id)
                    retry_detail = type(exc).__name__ + ": " + str(exc)[:400]
                    retry_job.setdefault("stages", {}).setdefault("script", {})
                    retry_job["stages"]["script"].update({
                        "status": "failed",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                        "detail": retry_detail,
                    })
                    retry_job["overall_status"] = "retryable"
                    retry_job["retryable_error"] = retry_detail
                    retry_job["recovery_state"] = "script_generation_retryable"
                    retry_job["recovery_note"] = "Keep the original approved idea/topic and retry complete script generation; do not create a duplicate job."
                    save_job(retry_job)
                except Exception as state_error:
                    print("Script retry state could not be saved:", type(state_error).__name__, str(state_error)[:180], flush=True)
                try:
                    set_standalone_quota_status(job_id, "failed", CREATOR_ID)
                except Exception:
                    pass

                incident_id = None
                try:
                    incident_id = report_creator_problem(
                        "story_generation", "Story script generation failed.", exc,
                        job_id=job_id
                    )
                except Exception as incident_error:
                    print("Story generation incident could not be queued:",
                          type(incident_error).__name__, str(incident_error)[:200],
                          flush=True)
                await context.bot.send_message(
                    chat_id=q.message.chat_id,
                    text=creator_problem_message(
                        "story generation",
                        f"{type(exc).__name__}: {exc}; job {job_id}",
                        guardian_attempted=True,
                    )
                    if incident_id else
                    "Problem occurred during story generation. Admin notification could not be confirmed."
                )

            finally:
                CURRENT_QUEUE_JOB.reset(queue_token)
                if queue_monitor is not None and not queue_monitor.done():
                    queue_monitor.cancel()
                    try:
                        await queue_monitor
                    except asyncio.CancelledError:
                        pass
                heartbeat_task.cancel()
                try:
                    from pipeline.state import load_job
                    current_job = load_job(job_id)
                    script_complete = (
                        current_job.get("stages", {}).get("script", {}).get("status")
                        == "complete"
                    )
                    with multibot_bridge.connect() as quota_db:
                        quota_row = quota_db.execute(
                            "SELECT status FROM standalone_quota_usage WHERE job_id=? AND creator_id=?",
                            (job_id, CREATOR_ID)
                        ).fetchone()
                    if quota_row and quota_row["status"] == "running":
                        if script_complete:
                            multibot_bridge.set_standalone_quota_activity(
                                job_id, False, CREATOR_ID
                            )
                        else:
                            multibot_bridge.set_standalone_quota_status(
                                job_id, "failed", CREATOR_ID
                            )
                            quota_row = {"status": "failed"}
                    # Preserve the exact failed job folder and approved idea.
                    if quota_row and quota_row["status"] in ("failed", "cancelled"):
                        from pipeline.state import load_job, save_job
                        retained = load_job(job_id)
                        retained["recovery_state"] = "script_failed_retained"
                        retained["recovery_note"] = (
                            "Script generation failed; source idea and diagnostics retained for recovery."
                        )
                        save_job(retained)
                except FileNotFoundError:
                    pass
                except Exception as cleanup_error:
                    print(
                        "Script job finalization needs recovery:",
                        type(cleanup_error).__name__, str(cleanup_error)[:200],
                        flush=True
                    )

        context.application.create_task(write_script_task())

    except Exception as exc:
        await q.message.reply_text(
            "Standalone idea migration error:\n" + type(exc).__name__ + ": " + str(exc)[:700]
        )




























async def script_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Create a Script Lab job directly from the creator's own topic."""
    message = update.effective_message

    if not allowed(update):
        await message.reply_text(
            "This bot is not linked to your Telegram account yet. Send /request first."
        )
        return

    if not production_access_allowed():
        await message.reply_text(
            "Production access is not currently authorized. Check /status or contact Admin."
        )
        return

    topic = " ".join(context.args or []).strip()
    if not topic:
        await message.reply_text(
            "Usage: /script Your story topic here\n\n"
            "Your topic goes directly to Script Lab. No assigned-niche filtering is applied."
        )
        return

    if len(topic) > 1200:
        await message.reply_text(
            "That topic is too long. Please keep it within 1,200 characters."
        )
        return

    job_id = None

    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)

        from pipeline.state import create_job, load_job, save_job, job_dir

        # Freeze the current Admin visual mode before script generation.
        control_db = Path.home() / "Mythveil" / "multibot" / "control.db"
        with sqlite3.connect(str(control_db), timeout=10) as db:
            row = db.execute(
                "SELECT production_mode FROM creators WHERE creator_id=?",
                (CREATOR_ID,)
            ).fetchone()
        production_mode = row[0] if row else None
        production_mode = normalize_production_mode(production_mode)

        from pipeline.niche_config import build_creator_topic_config

        # The neutral topic config is built from code so a new Creator never
        # depends on an ignored/local-only template file. The Admin assignment
        # selects the exact existing production branch and is frozen in the job.
        config = build_creator_topic_config(production_mode)

        config_dir = (
            Path.home() / "Mythveil" / "engine" / "config" /
            "niches" / "creator_generated"
        )
        config_dir.mkdir(parents=True, exist_ok=True)
        config_file = config_dir / ("creator_submitted_topic_" + uuid.uuid4().hex + ".json")
        temp_config = config_file.with_suffix(".json.tmp")
        temp_config.write_text(
            json.dumps(config, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8"
        )
        temp_config.replace(config_file)

        job = create_job(
            title=topic[:100],
            niche="Creator submitted topic",
            content_type="Original Fiction",
            premise=topic,
            niche_config_path=str(config_file),
            creator_id=CREATOR_ID
        )
        job_id = job["job_id"]
        job["production_mode_snapshot"] = production_mode
        job["production_mode_locked_at"] = datetime.now(timezone.utc).isoformat()
        job["source_type"] = "creator_submitted_topic"
        job["topic_source"] = "creator"
        job["telegram_chat_id"] = message.chat_id
        save_job(job)
        # A direct /script submission is the Creator explicitly choosing the topic.
        from pipeline.approvals import approve
        approve(job_id, "idea", approved_by="creator")

        multibot_root = str(Path.home() / "Mythveil" / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)

        from bridge import reserve_standalone_quota, set_standalone_quota_status, set_standalone_quota_activity

        try:
            reserve_standalone_quota(CREATOR_ID, job_id)
        except Exception:
            import shutil
            shutil.rmtree(job_dir(job_id), ignore_errors=True)
            try:
                config_file.unlink(missing_ok=True)
            except OSError as cleanup_error:
                print("Unused Script Lab topic config cleanup deferred:", type(cleanup_error).__name__, str(cleanup_error)[:180], flush=True)
            raise

        try:
            await message.reply_text(
                "Your topic has entered Script Lab.\n"
                "Job: " + job_id + "\n\n"
                "Writing the complete story now. Your topic may be original and does not need "
                "to match a trend niche. The visual pipeline follows your Admin-assigned "
                + production_mode.upper() + " mode. No images or video start before script approval."
            )
        except Exception as notify_error:
            # The quota and job are already durable. A Telegram notice failure must not strand the job.
            print("Script Lab reservation notice unavailable; continuing generation:",
                  type(notify_error).__name__, str(notify_error)[:180], flush=True)

        async def write_script_task():
            heartbeat_task = asyncio.create_task(
                standalone_quota_heartbeat(job_id, CREATOR_ID)
            )
            queue_message = None
            queue_monitor = None
            try:
                queue_message = await context.bot.send_message(
                    chat_id=message.chat_id,
                    text="Script Lab queue registered. Checking the live writer position.\nJob: " + job_id
                )
                queue_monitor = asyncio.create_task(
                    _creator_queue_status_monitor(context.bot, message.chat_id, job_id, "script", queue_message)
                )
            except Exception as notify_error:
                print("Script queue notice unavailable; continuing generation:",
                      type(notify_error).__name__, str(notify_error)[:180], flush=True)
            try:
                from intelligence import write_job_script, CURRENT_QUEUE_JOB
                queue_token = CURRENT_QUEUE_JOB.set(job_id)
                script_path, provider = await asyncio.to_thread(
                    write_job_script, job_id
                )

                from pipeline.production import validate_script
                script = await asyncio.to_thread(validate_script, job_id)
                set_standalone_quota_activity(job_id, False, CREATOR_ID)

                try:
                    await _deliver_creator_script_review(context.bot, "standard", job_id)
                except Exception as delivery_error:
                    print("Script Lab script is ready; Telegram review delivery remains pending:",
                          type(delivery_error).__name__, str(delivery_error)[:180], flush=True)

            except Exception as exc:
                try:
                    from pipeline.state import load_job, save_job
                    retry_job = load_job(job_id)
                    retry_detail = type(exc).__name__ + ": " + str(exc)[:400]
                    retry_job.setdefault("stages", {}).setdefault("script", {})
                    retry_job["stages"]["script"].update({
                        "status": "failed",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                        "detail": retry_detail,
                    })
                    retry_job["overall_status"] = "retryable"
                    retry_job["retryable_error"] = retry_detail
                    retry_job["recovery_state"] = "script_generation_retryable"
                    retry_job["recovery_note"] = "Keep the original approved topic and retry complete script generation; do not create a duplicate job."
                    save_job(retry_job)
                except Exception as state_error:
                    print("Script retry state could not be saved:", type(state_error).__name__, str(state_error)[:180], flush=True)

                try:
                    set_standalone_quota_status(job_id, "failed", CREATOR_ID)
                except Exception:
                    pass


                incident_id = None
                try:
                    incident_id = report_creator_problem(
                        "story_generation", "Story script generation failed.", exc,
                        job_id=job_id
                    )
                except Exception as incident_error:
                    print("Story generation incident could not be queued:",
                          type(incident_error).__name__, str(incident_error)[:200],
                          flush=True)
                await context.bot.send_message(
                    chat_id=message.chat_id,
                    text=creator_problem_message(
                        "story generation",
                        f"{type(exc).__name__}: {exc}; job {job_id}",
                        guardian_attempted=True,
                    )
                    if incident_id else
                    "Problem occurred during story generation. Admin notification could not be confirmed."
                )

            finally:
                try:
                    CURRENT_QUEUE_JOB.reset(queue_token)
                except Exception:
                    pass
                if queue_monitor is not None and not queue_monitor.done():
                    queue_monitor.cancel()
                    try:
                        await queue_monitor
                    except asyncio.CancelledError:
                        pass
                heartbeat_task.cancel()
                try:
                    from pipeline.state import load_job
                    current_job = load_job(job_id)
                    script_complete = (
                        current_job.get("stages", {}).get("script", {}).get("status")
                        == "complete"
                    )
                    with multibot_bridge.connect() as quota_db:
                        quota_row = quota_db.execute(
                            "SELECT status FROM standalone_quota_usage WHERE job_id=? AND creator_id=?",
                            (job_id, CREATOR_ID)
                        ).fetchone()
                    if quota_row and quota_row["status"] == "running":
                        if script_complete:
                            multibot_bridge.set_standalone_quota_activity(
                                job_id, False, CREATOR_ID
                            )
                        else:
                            multibot_bridge.set_standalone_quota_status(
                                job_id, "failed", CREATOR_ID
                            )
                            quota_row = {"status": "failed"}
                    # Preserve the exact failed job folder and approved idea.
                    if quota_row and quota_row["status"] in ("failed", "cancelled"):
                        from pipeline.state import load_job, save_job
                        retained = load_job(job_id)
                        retained["recovery_state"] = "script_failed_retained"
                        retained["recovery_note"] = (
                            "Script generation failed; source idea and diagnostics retained for recovery."
                        )
                        save_job(retained)
                except FileNotFoundError:
                    pass
                except Exception as cleanup_error:
                    print(
                        "Script job finalization needs recovery:",
                        type(cleanup_error).__name__, str(cleanup_error)[:200],
                        flush=True
                    )

        context.application.create_task(write_script_task())

    except Exception as exc:
        await message.reply_text(
            "Could not submit your topic to Script Lab:\n" +
            type(exc).__name__ + ": " + str(exc)[:600]
        )



async def show_held(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return

    import hashlib

    path = os.path.join(INBOX, "held_topics.json")
    try:
        with open(path, encoding="utf-8") as f:
            held = json.load(f)
    except (OSError, ValueError):
        held = []

    if not held:
        await update.effective_message.reply_text("No held topics.")
        return

    await update.effective_message.reply_text(
        "HELD TOPICS — choose PASS or DELETE.\n"
        "PASS moves a topic to the approved production queue. "
        "DELETE removes only that topic."
    )

    for number, item in enumerate(held, 1):
        url = item.get("url", "")
        topic_id = hashlib.sha256(url.encode("utf-8")).hexdigest()[:20]

        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("PASS", callback_data=f"ht:pass:{topic_id}"),
            InlineKeyboardButton("DELETE", callback_data=f"ht:delete:{topic_id}")
        ]])

        message = (
            f"{number}. {item.get('title', 'Untitled')}\n"
            f"Category: {item.get('area', 'Uncategorised')}\n"
            f"Source: {item.get('source', 'Unknown')}\n"
            f"Link: {url}"
        )
        await update.effective_message.reply_text(
            message[:3500],
            reply_markup=keyboard,
            disable_web_page_preview=True
        )


async def review_held_topic(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not allowed(update):
        await query.answer("Not authorised.", show_alert=True)
        return

    import hashlib
    _, decision, topic_id = query.data.split(":", 2)
    held_path = os.path.join(INBOX, "held_topics.json")
    try:
        with open(held_path, encoding="utf-8") as f:
            held = json.load(f)
        if not isinstance(held, list):
            held = []
    except (OSError, ValueError):
        held = []

    index = next(
        (i for i, entry in enumerate(held)
         if hashlib.sha256(entry.get("url", "").encode("utf-8")).hexdigest()[:20] == topic_id),
        None,
    )
    if index is None:
        await query.answer("This topic is no longer held.", show_alert=True)
        return

    item = held[index]
    title = item.get("title", "Untitled")

    if decision == "delete":
        held.pop(index)
        with open(held_path, "w", encoding="utf-8") as f:
            json.dump(held, f, indent=2, ensure_ascii=False)
        await query.answer("Deleted.")
        await query.edit_message_reply_markup(reply_markup=None)
        await query.message.reply_text("Deleted held topic: " + title)
        return

    if decision != "pass":
        await query.answer("Unknown choice.", show_alert=True)
        return

    url = item.get("url", "")
    approved_path = os.path.join(INBOX, "approved_topics.json")
    try:
        with open(approved_path, encoding="utf-8") as f:
            approved = json.load(f)
        if not isinstance(approved, list):
            approved = []
    except (OSError, ValueError):
        approved = []

    if not any(entry.get("url") == url for entry in approved):
        approved.append({
            "title": title,
            "area": item.get("area", ""),
            "url": url,
            "source": item.get("source", ""),
            "approved_at": datetime.now().isoformat(timespec="seconds"),
            "status": "approved",
        })
        with open(approved_path, "w", encoding="utf-8") as f:
            json.dump(approved, f, indent=2, ensure_ascii=False)

    held.pop(index)
    with open(held_path, "w", encoding="utf-8") as f:
        json.dump(held, f, indent=2, ensure_ascii=False)

    await query.answer("Topic approved.")
    await query.edit_message_reply_markup(reply_markup=None)
    await query.message.reply_text(
        "Held topic approved and saved: " + title
    )









async def creator2_one_time_resume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """One-time, exact-job recovery for Creator 2's two saved approved videos."""
    q = update.callback_query
    allowed_jobs = {
        "mv_20261107_073749_729096",
        "mv_20261107_073831_720388",
    }
    if CREATOR_ID != "creator_2" or not allowed(update):
        await q.answer("This recovery action is not available to this Creator.", show_alert=True)
        return
    if not q.data or not q.data.startswith("mvresume:"):
        return
    job_id = q.data.split(":", 1)[1]
    if job_id not in allowed_jobs:
        await q.answer("Unknown one-time recovery job.", show_alert=True)
        return

    await q.answer("Checking the saved job…")
    try:
        if not production_access_allowed():
            raise PermissionError("Admin has paused production or an incident is still open.")
        engine_root = str(Path.home() / "Mythveil" / "engine")
        multibot_root = str(Path.home() / "Mythveil" / "multibot")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        from pipeline.state import load_job, save_job
        from bridge import set_standalone_quota_status
        job = load_job(job_id)
        stages = job.get("stages") or {}
        if (
            job.get("job_id") != job_id
            or job.get("creator_id") != CREATOR_ID
            or job.get("overall_status") != "idea_approved"
            or (stages.get("script") or {}).get("status") != "complete"
        ):
            raise PermissionError("The saved job no longer matches its approved recovery state.")
        # Older saved jobs may predate frozen mode snapshots. Resolve those
        # from the current Admin assignment before normalization; normalizing
        # None first raises and prevents the one-time recovery from starting.
        mode_snapshot = job.get("production_mode_snapshot")
        if mode_snapshot is None or not str(mode_snapshot).strip():
            with sqlite3.connect(str(Path.home() / "Mythveil" / "multibot" / "control.db"), timeout=5) as db:
                row = db.execute(
                    "SELECT production_mode FROM creators WHERE creator_id=?",
                    (CREATOR_ID,),
                ).fetchone()
            if not row or not row[0]:
                raise PermissionError("Admin must assign this Creator to Cf, An or Ag before recovery.")
            mode = normalize_production_mode(row[0])
            mode_needs_lock = True
        else:
            mode = normalize_production_mode(mode_snapshot)
            mode_needs_lock = False
        provider_snapshot = job.get("video_provider_snapshot")
        provider = str(provider_snapshot or ("agnes" if mode == AG else "native")).strip().casefold()
        if mode not in {CF, AN, AG} or provider not in {"native", "agnes"}:
            raise PermissionError("The saved production mode/provider lock is missing or invalid.")
        if mode == AG and provider != "agnes":
            raise PermissionError("Agnes mode/provider snapshot is inconsistent.")
        if provider == "agnes":
            from pipeline.agnes_renderer import load_agnes_settings
            if not load_agnes_settings().get("api_key"):
                raise PermissionError("Agnes credentials are unavailable; no work was started.")

        db_path = Path.home() / "Mythveil" / "multibot" / "control.db"
        now = __import__("time").time()
        with sqlite3.connect(str(db_path), timeout=10) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT creator_id,status,work_active FROM standalone_quota_usage WHERE job_id=?",
                (job_id,),
            ).fetchone()
            if not row or row[0] != CREATOR_ID or row[1] != "running" or int(row[2] or 0) != 0:
                raise PermissionError("This job is already active or its quota reservation changed.")
            changed = db.execute(
                """UPDATE standalone_quota_usage
                   SET work_active=1,work_phase='video_recovery',
                       work_heartbeat=?,updated_at=?
                   WHERE job_id=? AND creator_id=? AND status='running' AND work_active=0""",
                (now, now, job_id, CREATOR_ID),
            ).rowcount
            if changed != 1:
                raise PermissionError("Another worker claimed this job first.")
            db.commit()

        await q.edit_message_reply_markup(reply_markup=None)
        await q.message.reply_text(
            "Recovery accepted for " + job_id
            + ". Continuing through the existing production CLI from saved stage state."
        )

        heartbeat_task = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
        lock_handle = None
        try:
            def acquire_lock():
                from model_queue import model_queue_lock
                handle = model_queue_lock("production:video", timeout=21600, job_id=job_id)
                handle.__enter__()
                return handle
            def release_lock(handle):
                if handle is not None:
                    handle.__exit__(None, None, None)

            lock_handle = await asyncio.to_thread(acquire_lock)
            if not production_access_allowed():
                raise PermissionError("Production was paused while this job waited in the queue.")
            # Freeze a legacy job's resolved Admin mode/provider before the
            # orchestrator loads it. This makes the recovery decision durable
            # and prevents a later Admin mode change from silently rerouting it.
            if mode_needs_lock or not job.get("video_provider_snapshot"):
                job["production_mode_snapshot"] = mode
                job.setdefault("production_mode_locked_at", datetime.now(timezone.utc).isoformat())
                job["video_provider_snapshot"] = provider
                job.setdefault("video_provider_locked_at", datetime.now(timezone.utc).isoformat())
                save_job(job)
            cli = str(Path.home() / "Mythveil" / "engine" / "production_cli.py")
            await asyncio.to_thread(run_production_cli, cli, job_id, engine_root)
            set_standalone_quota_status(job_id, "completed", CREATOR_ID)
            await q.message.reply_text(
                "Saved production resumed successfully for " + job_id
                + ". The normal review-delivery process will deliver the completed video."
            )
        except Exception as exc:
            try:
                set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
            try:
                incident_id = report_creator_problem(
                    "video_production",
                    "One-time saved-video recovery failed; completed stages retained.",
                    exc, job_id=job_id,
                )
            except Exception:
                incident_id = None
            retained = load_job(job_id)
            retained["recovery_state"] = "production_failed_retained"
            retained["recovery_note"] = (
                "One-time recovery failed. Approved script and completed stages were retained."
            )
            save_job(retained)
            await q.message.reply_text(
                "Recovery did not complete for " + job_id + ". The saved job and completed stages were retained. "
                + (f"Guardian incident {incident_id} was recorded. " if incident_id else "")
                + creator_problem_message(
                    "video production",
                    f"{type(exc).__name__}: {exc}; job {job_id}",
                    guardian_attempted=True,
                )
            )
        finally:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
            if lock_handle is not None:
                def _release():
                    lock_handle.__exit__(None, None, None)
                await asyncio.to_thread(_release)
    except Exception as exc:
        await q.answer(str(exc)[:180], show_alert=True)
        await q.message.reply_text(
            "Saved-video recovery was not started for " + job_id + ": "
            + type(exc).__name__ + " — " + str(exc)[:250]
        )


async def _safe_callback_ack(query, context, text=None, show_alert=False):
    """Acknowledge a Telegram callback at most once; expiry must never cancel an approved action."""
    if query is None:
        return False
    attempted = context.application.bot_data.setdefault("_mythveil_callback_ack_ids", set())
    query_id = str(query.id)
    if query_id in attempted:
        return False
    attempted.add(query_id)
    if len(attempted) > 4096:
        # Keep memory bounded; old callback IDs cannot become valid again.
        attempted.clear()
        attempted.add(query_id)
    try:
        await query.answer(text=text, show_alert=show_alert)
        return True
    except Exception as exc:
        # Telegram callback acknowledgements expire quickly. This is a UI
        # acknowledgement failure, not an approval/production failure.
        print(
            "Telegram callback acknowledgement unavailable; continuing durable action:",
            type(exc).__name__, str(exc)[:180], flush=True
        )
        return False


async def standalone_script_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await _safe_callback_ack(q, context, "Not authorised.", show_alert=True)
        return
    await _safe_callback_ack(q, context, "Processing script decision…")
    _, decision, job_id = q.data.split(":", 2)
    if not owns_job(job_id):
        await _safe_callback_ack(q, context, "This job does not belong to this Creator Bot.", show_alert=True)
        return
    engine_root = str(Path.home() / "Mythveil" / "engine")
    sys.path.insert(0, engine_root)
    from pipeline.approvals import approve
    from pipeline.state import set_stage, load_job, job_dir, save_job

    if decision == "reject":
        job = load_job(job_id)
        job["overall_status"] = "script_rejected"
        save_job(job)
        multibot_root = str(Path.home() / "Mythveil" / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        from bridge import set_standalone_quota_status
        set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
        await q.edit_message_reply_markup(reply_markup=None)
        await q.message.reply_text("Script rejected. No images, audio or video were generated.")
        return

    if decision != "approve":
        return

    try:
        import sqlite3
        job = load_job(job_id)
        if job.get("overall_status") == "cancelled":
            raise PermissionError("This job was cancelled.")
        if job.get("production_started_at"):
            raise PermissionError("Production was already started for this job.")
        if job.get("stages", {}).get("script", {}).get("status") != "complete":
            raise PermissionError("The complete validated script is not ready.")

        db_path = Path.home() / "Mythveil" / "multibot" / "control.db"
        with sqlite3.connect(str(db_path), timeout=10) as db:
            db.row_factory = sqlite3.Row
            reservation = db.execute(
                "SELECT status,creator_id FROM standalone_quota_usage WHERE job_id=?",
                (job_id,)
            ).fetchone()
            if not reservation or reservation["status"] != "running" or reservation["creator_id"] != CREATOR_ID:
                raise PermissionError("An active Admin quota reservation is required.")

            # Existing jobs keep their frozen mode. Only older jobs without
            # a snapshot inherit the creator's current Admin assignment.
            mode = job.get("production_mode_snapshot")
            if mode is None:
                row = db.execute(
                    "SELECT production_mode FROM creators WHERE creator_id=?",
                    (CREATOR_ID,)
                ).fetchone()
                mode = row["production_mode"] if row else None

        mode = normalize_production_mode(mode)
        if mode not in {CF, AN, AG}:
            raise PermissionError("Admin must assign this Creator to Cf, An or Ag production before approval.")

        # Ag is a first-class Admin-assigned mode. Preserve explicit legacy provider
        # snapshots, but new Cf/An jobs stay on their native renderer.
        video_provider = str(
            job.get("video_provider_snapshot") or ("agnes" if mode == AG else "native")
        ).strip().casefold()
        if mode == AG and video_provider != "agnes":
            raise PermissionError("Ag mode requires the Agnes renderer; refusing an inconsistent provider snapshot.")
        if video_provider not in {"native", "agnes"}:
            raise PermissionError("Creator video provider must be native or Agnes.")
        if video_provider == "agnes":
            from pipeline.agnes_renderer import load_agnes_settings
            if not load_agnes_settings().get("api_key"):
                raise PermissionError(
                    "Ag mode requires an Agnes API key. Configure the private key before "
                    "approving this production job."
                )

        # Persist Admin mode and provider locks before recording idea approval.
        # Restore the original manifest if approval cannot be recorded.
        original_job = dict(job)
        job["production_mode_snapshot"] = mode
        job.setdefault("production_mode_locked_at", datetime.now(timezone.utc).isoformat())
        job["video_provider_snapshot"] = video_provider
        job.setdefault("video_provider_locked_at", datetime.now(timezone.utc).isoformat())
        job["production_started_at"] = datetime.now(timezone.utc).isoformat()
        save_job(job)
        try:
            approve(job_id, "idea", approved_by="creator")
        except Exception:
            from pipeline.state import save_job
            save_job(original_job)
            raise
        mode_label = video_provider_label("creator", mode, video_provider)
        await q.edit_message_reply_markup(reply_markup=None)
        queue_message = None
        try:
            queue_message = await q.message.reply_text(
                "Script approved. Entering the shared video production queue for "
                + mode_label + ".\nJob: " + job_id
            )
        except Exception as notify_error:
            print("Production queue notice unavailable; continuing:",
                  type(notify_error).__name__, str(notify_error)[:180], flush=True)

        multibot_root = str(Path.home() / "Mythveil" / "multibot")
        if multibot_root not in sys.path:
            sys.path.insert(0, multibot_root)
        from bridge import set_standalone_quota_activity
        set_standalone_quota_activity(job_id, True, CREATOR_ID, "video_production")

        async def production_task():
            heartbeat_task = asyncio.create_task(
                standalone_quota_heartbeat(job_id, CREATOR_ID)
            )
            queue_monitor = (
                asyncio.create_task(
                    _creator_queue_status_monitor(context.bot, q.message.chat_id, job_id, "production", queue_message)
                ) if queue_message is not None else None
            )
            import fcntl

            from bridge import set_standalone_quota_status

            lock_path = Path.home() / "Mythveil" / "engine" / "production_global.lock"
            lock_handle = None

            def acquire_global_lock():
                from model_queue import model_queue_lock
                handle = model_queue_lock("production:video", timeout=21600, job_id=job_id)
                handle.__enter__()
                return handle

            def release_global_lock(handle):
                if handle is not None:
                    handle.__exit__(None, None, None)

            async def notify_progress(message):
                try:
                    await context.bot.send_message(
                        chat_id=q.message.chat_id,
                        text=message
                    )
                except Exception as notify_error:
                    print(
                        "Production progress notification failed:",
                        repr(notify_error), flush=True
                    )

            try:
                await notify_progress(
                    "Your video is in the shared production queue. It will start when the current video finishes."
                )

                # One cross-process lock protects the complete production sequence.
                lock_handle = await asyncio.to_thread(acquire_global_lock)

                await notify_progress(
                    "Your production slot is ready. Preparing the " + mode_label + "."
                )

                cli = str(Path.home() / "Mythveil" / "engine" / "production_cli.py")
                if mode not in {CF, AN, AG}:
                    raise PermissionError("Admin production assignment must be Cf, An or Ag.")
                # Recheck after the shared queue wait, immediately before
                # spawning production. An incident raised while queued pauses
                # this task without killing any already-running renderer.
                if not production_access_allowed():
                    raise PermissionError(
                        "Production is paused by Admin or an unresolved Creator incident."
                    )
                await asyncio.to_thread(run_production_cli, cli, job_id, engine_root)

                # The shared review-delivery loop sends the completed MP4.
                # It records the Telegram message ID and recovers after restarts.
                set_standalone_quota_status(job_id, "completed", CREATOR_ID)
            except Exception as exc:
                try:
                    set_standalone_quota_status(job_id, "failed", CREATOR_ID)
                except Exception:
                    pass
                incident_id = None
                try:
                    incident_id = report_creator_problem(
                        "video_production",
                        "Video production failed; exact job and stage diagnostics retained.",
                        exc, job_id=job_id
                    )
                except Exception as incident_error:
                    print("Production incident could not be queued:",
                          type(incident_error).__name__, str(incident_error)[:200],
                          flush=True)
                await context.bot.send_message(
                    chat_id=q.message.chat_id,
                    text=creator_problem_message(
                        "video production",
                        f"{type(exc).__name__}: {exc}; job {job_id}",
                        guardian_attempted=True,
                    ) if incident_id else
                    f"Video production failed for {job_id}. "
                    "The job is retained; Admin notification could not be confirmed."
                )
            finally:
                if queue_monitor is not None and not queue_monitor.done():
                    queue_monitor.cancel()
                    try:
                        await queue_monitor
                    except asyncio.CancelledError:
                        pass
                heartbeat_task.cancel()
                try:
                    with multibot_bridge.connect() as quota_db:
                        quota_row = quota_db.execute(
                            "SELECT status FROM standalone_quota_usage WHERE job_id=? AND creator_id=?",
                            (job_id, CREATOR_ID)
                        ).fetchone()
                    if quota_row and quota_row["status"] == "running":
                        multibot_bridge.set_standalone_quota_status(
                            job_id, "failed", CREATOR_ID
                        )
                        quota_row = {"status": "failed"}
                    if quota_row and quota_row["status"] in ("failed", "cancelled"):
                        # Retain the approved script and all completed stages in
                        # engine/jobs. A stage-level recovery can continue safely.
                        from pipeline.state import load_job, save_job
                        retained = load_job(job_id)
                        retained["recovery_state"] = "production_failed_retained"
                        retained["recovery_note"] = (
                            "Video production failed; approved script and completed stages retained."
                        )
                        save_job(retained)
                except FileNotFoundError:
                    pass
                except Exception as cleanup_error:
                    print(
                        "Production job finalization needs recovery:",
                        type(cleanup_error).__name__, str(cleanup_error)[:200],
                        flush=True
                    )
                if lock_handle is not None:
                    await asyncio.to_thread(release_global_lock, lock_handle)

        context.application.create_task(production_task())
    except Exception as exc:
        # A failed or incomplete script is not resumable. Retire only that
        # exact inactive job and tell Creator to submit a fresh one.
        script_not_ready = False
        try:
            failed_job = load_job(job_id)
            script_not_ready = (
                failed_job.get("creator_id") == CREATOR_ID
                and failed_job.get("stages", {}).get("script", {}).get("status") != "complete"
            )
        except Exception:
            script_not_ready = False
        try:
            from bridge import set_standalone_quota_status
            set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            if script_not_ready:
                failed_job = load_job(job_id)
                failed_job["overall_status"] = "failed"
                failed_job["recovery_state"] = "script_approval_failed_retired"
                failed_job["recovery_note"] = (
                    "This job is permanently retired and will not be resumed. "
                    "The original idea and diagnostics are retained for review; submit a new job."
                )
                failed_stage = failed_job.setdefault("stages", {}).setdefault("script", {})
                failed_stage["status"] = "failed"
                failed_stage["detail"] = (
                    type(exc).__name__ + ": " + str(exc)[:500]
                )
                from pipeline.state import save_job
                save_job(failed_job)
                multibot_bridge.queue_support_admin_update(
                    "guardian-script-failed:" + job_id, CREATOR_ID,
                    "Script validation/approval failed; this exact job is permanently retired. "
                    "Creator must submit a new job.",
                    job_id=job_id,
                    details={"cause_type": type(exc).__name__,
                             "cause": str(exc)[:500],
                             "creator_instruction": "submit a new job",
                             "permanently_retired": True,
                             "production_success": False,
                             "recovery_verified": False},
                )
        except Exception as cleanup_error:
            print(
                "Script-approval quota/job cleanup failed:",
                type(cleanup_error).__name__, str(cleanup_error)[:180],
                flush=True
            )
        if script_not_ready:
            await q.message.reply_text(
                "The script was not ready or failed validation. This job is permanently retired and will not be resumed. "
                "The original idea and diagnostics remain available for review; submit a new job. "
                "Unrelated production work can continue."
            )
        else:
            await q.message.reply_text("Approval failed: " + type(exc).__name__ + ": " + str(exc)[:500])


async def standalone_discard_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return

    _, job_id = q.data.split(":", 1)
    if not owns_job(job_id):
        await q.answer("This job does not belong to this Creator Bot.", show_alert=True)
        return

    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)

        from pipeline.state import load_job, cancel_job

        job = load_job(job_id)
        if job.get("overall_status") == "cancelled":
            await q.answer("This job is already discarded.", show_alert=True)
            return

        stages = job.get("stages", {})
        if stages.get("private_upload", {}).get("status") == "complete":
            await q.answer("This job has already been privately uploaded.", show_alert=True)
            return
        if stages.get("public_release", {}).get("status") == "complete":
            await q.answer("This job has already been publicly released.", show_alert=True)
            return

        cancel_job(
            job_id,
            reason="Creator selected Discard. Generated files were preserved.",
            cancelled_by=CREATOR_ID
        )

        set_standalone_quota_status = multibot_bridge.set_standalone_quota_status
        set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)

        await q.answer("Job discarded. Files were preserved.")
        await q.edit_message_caption(
            caption="Discarded: " + job_id +
            "\nThe generated MP4 remains attached above for download. No files were deleted.",
            reply_markup=None
        )

    except Exception as exc:
        await q.answer("Discard failed.", show_alert=True)
        await q.message.reply_text(
            "Discard could not be recorded: " +
            type(exc).__name__ + ": " + str(exc)[:500]
        )

_review_delivery_lock = asyncio.Lock()


def _review_video_title(job_id, job=None):
    """Resolve the human-readable script title; never expose internal job IDs."""
    from pipeline.state import job_dir, load_job
    current = job if isinstance(job, dict) else load_job(job_id)
    script_path = job_dir(job_id) / "script" / "script.json"
    try:
        script = json.loads(script_path.read_text(encoding="utf-8"))
        title = str(script.get("title") or "").strip()
    except (OSError, ValueError, TypeError):
        title = ""
    if not title:
        title = str(current.get("title") or "").strip()
    if not title:
        title = str(current.get("question") or "").strip()
    return title[:180] if title else "Untitled video"


def _review_video_filename(job_id):
    """Use a safe, recognizable title as Telegram's uploaded MP4 filename."""
    title = _review_video_title(job_id)
    safe = re.sub(r"[\\/:*?\"<>|\x00-\x1f\x7f]+", " ", title)
    safe = re.sub(r"\s+", " ", safe).strip(" .-_")[:100].rstrip(" .-_")
    return (safe or "Mythveil Video") + ".mp4"


async def _deliver_pending_review_videos(bot):
    engine_root = str(Path.home() / "Mythveil" / "engine")
    if engine_root not in sys.path:
        sys.path.insert(0, engine_root)

    from pipeline.state import load_job, save_job, set_stage
    from pipeline.delivery import select_telegram_video

    jobs_root = Path(engine_root) / "jobs"
    delivered = []
    skipped = []
    errors = []

    async with _review_delivery_lock:
        if not jobs_root.is_dir():
            return delivered, skipped, errors

        for folder in sorted(jobs_root.iterdir()):
            if not folder.is_dir() or not (folder / "job.json").is_file():
                continue

            lock_handle = None
            try:
                lock_path = folder / ".review_video_delivery.lock"
                lock_handle = lock_path.open("a+")
                try:
                    fcntl.flock(
                        lock_handle.fileno(),
                        fcntl.LOCK_EX | fcntl.LOCK_NB
                    )
                except BlockingIOError:
                    lock_handle.close()
                    lock_handle = None
                    skipped.append(
                        folder.name + " (another process is handling delivery)"
                    )
                    continue

                job = load_job(folder.name)

                # Strict isolation: each Creator Bot handles only its own jobs.
                if job.get("creator_id") != CREATOR_ID:
                    continue

                stages = job.get("stages", {})
                approvals = job.get("approvals", {})

                if (
                    stages.get("render", {}).get("status") != "complete"
                    or stages.get("video_review", {}).get("status") != "waiting"
                    or approvals.get("finished_video") is not False
                    or approvals.get("private_upload") is not False
                    or approvals.get("public_release") is not False
                    or job.get("overall_status") == "cancelled"
                ):
                    continue

                outputs = job.setdefault("outputs", {})
                if outputs.get("review_video_message_id"):
                    skipped.append(folder.name + " (already delivered)")
                    continue

                delivery_status = outputs.get("review_video_delivery_status")
                if delivery_status in ("sending", "uncertain", "sent", "blocked"):
                    skipped.append(
                        folder.name + " (delivery held for inspection: " +
                        delivery_status + ")"
                    )
                    continue

                chat_id = job.get("telegram_chat_id")
                if not chat_id:
                    # Older jobs may predate the per-job chat snapshot. Recover
                    # only from the registered identity for this exact running bot.
                    identity = multibot_bridge.get_creator_notification_identity(CREATOR_ID)
                    try:
                        registered_bot_id = int(identity.get("telegram_bot_id")) if identity else 0
                        registered_chat_id = int(identity.get("chat_id")) if identity and identity.get("chat_id") else 0
                        current_bot_id = int(bot.id)
                    except (TypeError, ValueError):
                        registered_bot_id = registered_chat_id = current_bot_id = 0
                    if registered_bot_id and registered_bot_id == current_bot_id and registered_chat_id:
                        chat_id = registered_chat_id
                        job["telegram_chat_id"] = registered_chat_id
                        save_job(job)
                    else:
                        if delivery_status != "blocked_missing_chat_id":
                            outputs["review_video_delivery_status"] = "blocked_missing_chat_id"
                            outputs["review_video_delivery_error"] = (
                                "No verified chat ID is available in the Creator job or registered bot identity."
                            )
                            save_job(job)
                        skipped.append(folder.name + " (review delivery held: verified Creator chat ID missing)")
                        continue
                if delivery_status == "blocked_missing_chat_id":
                    outputs.pop("review_video_delivery_status", None)
                    outputs.pop("review_video_delivery_error", None)
                    save_job(job)

                try:
                    video = select_telegram_video(folder.name)
                except FileNotFoundError:
                    set_stage(
                        folder.name,
                        "video_review",
                        "failed",
                        "Review delivery stopped: no final MP4 exists. Preview files are not accepted."
                    )
                    skipped.append(folder.name + " (final MP4 missing; stopped)")
                    continue

                keyboard = InlineKeyboardMarkup([[
                    InlineKeyboardButton(
                        "Approve finished video",
                        callback_data="mvideo:approve:" + folder.name
                    ),
                    InlineKeyboardButton(
                        "Discard",
                        callback_data="mdiscard:" + folder.name
                    ),
                ]])

                # Claim delivery durably BEFORE contacting Telegram. If the
                # response is lost or the process stops, never resend blindly.
                outputs["review_video_delivery_status"] = "sending"
                outputs["review_video_delivery_started_at"] = (
                    datetime.now().astimezone().isoformat()
                )
                save_job(job)

                target_chat_id = validate_creator_private_chat(CREATOR_ID, chat_id)
                with video.open("rb") as video_file:
                    message = await bot.send_video(
                        chat_id=target_chat_id,
                        video=InputFile(video_file, filename=_review_video_filename(folder.name)),
                        caption="MYTHVEIL FINAL VIDEO REVIEW\n" + _review_video_title(folder.name, job),
                        reply_markup=keyboard
                    )
                record_creator_delivery(
                    CREATOR_ID, folder.name, "review_video", target_chat_id, message
                )

                outputs["review_video_message_id"] = message.message_id
                outputs["review_video_delivery_status"] = "sent"
                outputs["review_video_delivered_at"] = (
                    datetime.now().astimezone().isoformat()
                )
                save_job(job)
                delivered.append(folder.name)

            except Exception as exc:
                # A failed/uncertain send is not retried automatically.
                try:
                    failed_job = load_job(folder.name)
                    failed_outputs = failed_job.setdefault("outputs", {})
                    if failed_outputs.get("review_video_delivery_status") == "sending":
                        permanent_recipient_error = multibot_bridge._is_permanent_telegram_delivery_error(exc)
                        failed_outputs["review_video_delivery_status"] = (
                            "blocked" if permanent_recipient_error else "uncertain"
                        )
                        failed_outputs["review_video_delivery_error"] = (
                            type(exc).__name__ + ": " + str(exc)[:250]
                        )
                        save_job(failed_job)
                except Exception as state_error:
                    print(
                        "Could not persist uncertain review delivery:",
                        folder.name, repr(state_error), flush=True
                    )

                errors.append(
                    folder.name + ": " + type(exc).__name__ + ": " + str(exc)[:250]
                )
            finally:
                if lock_handle is not None:
                    try:
                        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
                    finally:
                        lock_handle.close()

    return delivered, skipped, errors


async def _deliver_recovered_workflow_review(application, pipeline_name, job_id):
    """Deliver a completed How/What If MP4 once, without repeating uncertain sends."""
    pipeline = __import__(
        {"how": "pipeline.how_pipeline", "whatif": "pipeline.whatif_pipeline", "why": "pipeline.why_pipeline"}[pipeline_name],
        fromlist=["load_job"],
    )
    job = await asyncio.to_thread(pipeline.load_job, job_id)
    if (job.get("creator_id") != CREATOR_ID
            or job.get("stages", {}).get("render", {}).get("status") != "complete"
            or job.get("stages", {}).get("video_review", {}).get("status") != "awaiting_approval"):
        return False
    outputs = job.setdefault("outputs", {})
    if outputs.get("review_video_message_id") or outputs.get("review_delivery_status") == "sent":
        return False
    if outputs.get("review_delivery_status") in {"sending", "uncertain", "blocked"}:
        return False
    video_value = outputs.get("telegram_video")
    if not video_value:
        raise FileNotFoundError("Completed workflow has no saved Telegram MP4 path.")
    video_path = Path(video_value)
    if video_path.is_symlink() or not video_path.is_file() or video_path.stat().st_size < 20000:
        raise FileNotFoundError("Completed workflow Telegram MP4 is missing or unsafe.")
    chat_id = job.get("telegram_chat_id")
    if not chat_id:
        identity = multibot_bridge.get_creator_notification_identity(CREATOR_ID)
        if not identity or not identity.get("chat_id"):
            raise PermissionError("No verified Creator chat is available for final-video review.")
        chat_id = int(identity["chat_id"])
        job["telegram_chat_id"] = chat_id
    outputs["review_delivery_status"] = "sending"
    outputs["review_delivery_started_at"] = datetime.now(timezone.utc).isoformat()
    await asyncio.to_thread(pipeline.save_job, job)
    callback = {"how": "how:video:approve:", "whatif": "whatif:video:approve:", "why": "why:video:approve:"}[pipeline_name] + job_id
    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton("Approve final video", callback_data=callback),
        InlineKeyboardButton("Reject video", callback_data=(
            {"how": "how:video:reject:", "whatif": "whatif:video:reject:", "why": "why:video:reject:"}[pipeline_name]
        ) + job_id),
    ]])
    try:
        target_chat_id = validate_creator_private_chat(CREATOR_ID, int(chat_id))
        with video_path.open("rb") as video_file:
            message = await application.bot.send_video(
                chat_id=target_chat_id, video=InputFile(video_file, filename=_review_video_filename(job_id)),
                caption=pipeline.video_review_text(job_id),
                reply_markup=keyboard, supports_streaming=True,
            )
        record_creator_delivery(CREATOR_ID, job_id, "review_video", target_chat_id, message)
        current = await asyncio.to_thread(pipeline.load_job, job_id)
        current_outputs = current.setdefault("outputs", {})
        current_outputs["review_video_message_id"] = message.message_id
        current_outputs["review_delivery_status"] = "sent"
        current_outputs["review_delivered_at"] = datetime.now(timezone.utc).isoformat()
        await asyncio.to_thread(pipeline.save_job, current)
        await asyncio.to_thread(
            multibot_bridge.set_standalone_quota_activity, job_id, False, CREATOR_ID
        )
        return True
    except Exception as exc:
        current = await asyncio.to_thread(pipeline.load_job, job_id)
        current_outputs = current.setdefault("outputs", {})
        if current_outputs.get("review_delivery_status") == "sending":
            permanent = multibot_bridge._is_permanent_telegram_delivery_error(exc)
            current_outputs["review_delivery_status"] = "blocked" if permanent else "uncertain"
            current_outputs["review_delivery_error"] = type(exc).__name__ + ": " + str(exc)[:250]
            await asyncio.to_thread(pipeline.save_job, current)
        await asyncio.to_thread(
            multibot_bridge.set_standalone_quota_activity, job_id, False, CREATOR_ID
        )
        raise


def _unresolved_agnes_task_record(job_folder):
    """Return an ambiguous Agnes clip submission that must never be blindly POSTed again."""
    for ledger_path in (
        Path(job_folder) / "render" / "agnes" / "agnes_task_ledger.json",
        Path(job_folder) / "render" / "agnes_task_ledger.json",
        Path(job_folder) / "agnes_task_ledger.json",
    ):
        if ledger_path.is_symlink() or not ledger_path.is_file():
            continue
        try:
            ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if not isinstance(ledger, dict):
            continue
        for clip_key, record in ledger.items():
            if not isinstance(record, dict):
                continue
            status = str(record.get("status") or "").strip().casefold()
            if status in {"submitting", "submission_unknown"} and not record.get("video_id"):
                return str(clip_key)[:160], status
    return None




def _recovery_manifest_priority(manifest_path):
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
        attempts = max(0, int(data.get("production_recovery_attempts", 0) or 0))
        return (min(attempts, 2), -manifest_path.stat().st_mtime)
    except (OSError, ValueError, TypeError):
        return (0, 0)


async def _archive_twice_failed_job(application, pipeline_name, jobs_root, manifest_path, job_id):
    """Archive a twice-failed approved job; never destroy its script or production assets."""
    try:
        if manifest_path.is_symlink() or not manifest_path.is_file():
            return False
        jobs_root = Path(jobs_root).resolve()
        job_dir = manifest_path.parent
        if job_dir.is_symlink() or job_dir.resolve().parent != jobs_root:
            return False
        job = json.loads(manifest_path.read_text(encoding="utf-8"))
        if job.get("job_id") != job_id or job.get("creator_id") != CREATOR_ID:
            return False
        if int(job.get("production_recovery_attempts", 0) or 0) < 2:
            return False
        approvals, outputs = job.get("approvals") or {}, job.get("outputs") or {}
        if (approvals.get("private_upload") or approvals.get("public_release")
                or outputs.get("review_delivery_status") in {"sending", "uncertain", "blocked"}
                or outputs.get("youtube_video_id") or outputs.get("public_video_id")
                or job.get("recovery_state") == "awaiting_provider_reconciliation"):
            job["recovery_state"] = "awaiting_external_reconciliation"
            job["recovery_note"] = (
                "Recovery failed, but external submission or delivery may have completed. "
                "The approved job and assets are retained for manual reconciliation."
            )
            if pipeline_name == "standard":
                from pipeline.state import save_job
                await asyncio.to_thread(save_job, job)
            else:
                pipeline = __import__({"how": "pipeline.how_pipeline", "whatif": "pipeline.whatif_pipeline", "why": "pipeline.why_pipeline"}[pipeline_name], fromlist=["save_job"])
                await asyncio.to_thread(pipeline.save_job, job)
            return False

        db_path = Path.home() / "Mythveil" / "multibot" / "control.db"
        with sqlite3.connect(str(db_path), timeout=5) as db:
            row = db.execute("SELECT telegram_chat_id FROM creators WHERE creator_id=?", (CREATOR_ID,)).fetchone()
        if not row or not row[0]:
            return False

        # Re-read immediately before the move; archive only the exact inactive job.
        latest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if (latest.get("job_id") != job_id or latest.get("creator_id") != CREATOR_ID
                or int(latest.get("production_recovery_attempts", 0) or 0) < 2):
            return False
        archive_root = jobs_root.parent / "trash"
        if archive_root.is_symlink():
            return False
        archive_root.mkdir(parents=True, exist_ok=True)
        archive_root = archive_root.resolve()
        if archive_root.parent != jobs_root.parent or archive_root == jobs_root:
            return False
        archive_dir = archive_root / job_id
        if archive_dir.exists() or archive_dir.is_symlink():
            print("Twice-failed job archive already exists; refusing overwrite:", job_id, flush=True)
            return False
        os.replace(str(job_dir), str(archive_dir))
        record = {
            "job_id": job_id,
            "creator_id": CREATOR_ID,
            "workflow": pipeline_name,
            "production_recovery_attempts": int(latest.get("production_recovery_attempts", 0) or 0),
            "archived_at": datetime.now(timezone.utc).isoformat(),
            "reason": "Two automatic production recovery attempts failed; approved work retained for diagnosis.",
        }
        (archive_dir / "trash_record.json").write_text(
            json.dumps(record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        try:
            await application.bot.send_message(
                chat_id=int(row[0]),
                text=(
                    f"VIDEO JOB ARCHIVED AFTER TWO FAILED RECOVERY ATTEMPTS\n"
                    f"Job: {job_id}\nWorkflow: {pipeline_name}\n"
                    "The approved script and production files are retained in the recovery archive. "
                    "No new job was created and no upload or publication was performed."
                ),
            )
        except Exception as notify_error:
            print("Archived-job notification failed:", job_id, type(notify_error).__name__, str(notify_error)[:180], flush=True)
        await asyncio.to_thread(multibot_bridge.set_standalone_quota_status, job_id, "cancelled", CREATOR_ID)
        print("TWICE-FAILED PRODUCTION JOB ARCHIVED (ASSETS RETAINED):", CREATOR_ID, pipeline_name, job_id, flush=True)
        return True
    except Exception as archive_error:
        print("Twice-failed job archival deferred; original job retained:", job_id, type(archive_error).__name__, str(archive_error)[:200], flush=True)
        return False


async def creator_production_recovery_loop(application):
    """Automatically resume approved production after Guardian clears a recoverable failure."""
    root = Path.home() / "Mythveil" / "engine"
    roots = (
        ("standard", root / "jobs"),
        ("how", root / "how_jobs"),
        ("whatif", root / "whatif_jobs"),
        ("why", root / "why_jobs"),
    )
    while True:
        try:
            if production_access_allowed():
                handled = False
                manifest_entries = []
                for pipeline_name, jobs_root in roots:
                    if not jobs_root.is_dir() or jobs_root.is_symlink():
                        continue
                    for candidate in jobs_root.glob("*/job.json"):
                        manifest_entries.append((_recovery_manifest_priority(candidate), pipeline_name, jobs_root, candidate))
                for _, pipeline_name, jobs_root, manifest_path in sorted(manifest_entries, key=lambda item: item[0]):
                    if manifest_path.is_symlink() or not manifest_path.is_file():
                        continue
                    job_id = manifest_path.parent.name
                    try:
                        job = json.loads(manifest_path.read_text(encoding="utf-8"))
                        if job.get("job_id") != job_id or job.get("creator_id") != CREATOR_ID:
                            continue
                        stages = job.get("stages") or {}
                        approvals = job.get("approvals") or {}
                        if job.get("overall_status") in {
                            "cancelled", "script_rejected", "video_rejected",
                            "finished_video_approved",
                        }:
                            continue
                        script_approved = (
                            bool(approvals.get("idea")) if pipeline_name == "standard"
                            else bool(approvals.get("script"))
                        )
                        if not script_approved or (stages.get("script") or {}).get("status") != "complete":
                            continue

                        # An ambiguous Agnes create response is a hard reconciliation
                        # boundary. Never let the generic cooldown loop submit that clip again.
                        unresolved_agnes = _unresolved_agnes_task_record(manifest_path.parent)
                        if unresolved_agnes:
                            clip_key, ledger_status = unresolved_agnes
                            job["overall_status"] = "production_failed_retained"
                            job["recovery_state"] = "awaiting_provider_reconciliation"
                            job["recovery_note"] = (
                                "Agnes clip " + clip_key + " is " + ledger_status
                                + " with no provider video ID. Automatic rendering is held to prevent "
                                  "a duplicate paid submission. Reconcile the original task in the Agnes "
                                  "provider account; only then update the ledger with a confirmed video ID "
                                  "or a confirmed rejection before recovery can resume."
                            )
                            if pipeline_name == "standard":
                                from pipeline.state import save_job
                                await asyncio.to_thread(save_job, job)
                            else:
                                held_pipeline = __import__(
                                    {"how": "pipeline.how_pipeline", "whatif": "pipeline.whatif_pipeline", "why": "pipeline.why_pipeline"}[pipeline_name],
                                    fromlist=["save_job"],
                                )
                                await asyncio.to_thread(held_pipeline.save_job, job)
                            continue

                        # A missing pinned OSATURA binary is an installation dependency,
                        # not a transient render failure. Wait for the binary to appear.
                        if pipeline_name == "standard" and (stages.get("render") or {}).get("status") == "failed":
                            try:
                                from pipeline.niche_config import resolve_production_mode
                                from production_modes import AN
                                if resolve_production_mode(job) == AN:
                                    from pipeline.osatura_renderer import resolve_osatura_binary
                                    resolve_osatura_binary()
                            except FileNotFoundError as renderer_error:
                                job["overall_status"] = "production_failed_retained"
                                job["recovery_state"] = "awaiting_renderer_install"
                                job["recovery_note"] = (
                                    "The approved job is frozen to An, but its pinned OSATURA CLI is not installed. "
                                    "Automatic retries are held because they cannot repair a missing executable. "
                                    "Install and verify the pinned OSATURA runtime; the saved script and completed "
                                    "audio/assets remain intact."
                                )
                                from pipeline.state import save_job
                                await asyncio.to_thread(save_job, job)
                                continue

                        # Once the final video is ready, do not rerender it. Only
                        # repair its local quota bookkeeping or review delivery.
                        render_complete = (stages.get("render") or {}).get("status") == "complete"
                        review_status = (stages.get("video_review") or {}).get("status")
                        if render_complete and review_status in {"waiting", "awaiting_approval"}:
                            if pipeline_name == "standard":
                                await asyncio.to_thread(
                                    multibot_bridge.set_standalone_quota_status,
                                    job_id, "completed", CREATOR_ID
                                )
                            else:
                                await _deliver_recovered_workflow_review(
                                    application, pipeline_name, job_id
                                )
                            continue
                        if review_status in {"complete", "awaiting_approval"}:
                            continue

                        recovery_state = str(job.get("recovery_state") or "")
                        stage_failed = any(
                            (stages.get(name) or {}).get("status") == "failed"
                            for name in (("images", "audio_captions", "render")
                                         if pipeline_name == "standard" else ("audio", "render"))
                        )
                        interrupted = (
                            job.get("overall_status") in {"production_resuming", "production_recovering"}
                            or recovery_state in {"production_failed_retained", "production_recovery_running"}
                            or stage_failed
                        )
                        if not interrupted:
                            continue
                        if job.get("outputs", {}).get("review_delivery_status") in {"sending", "uncertain", "blocked"}:
                            continue
                        attempts = int(job.get("production_recovery_attempts", 0) or 0)
                        if attempts >= 2:
                            if recovery_state == "production_failed_retained":
                                await _archive_twice_failed_job(
                                    application, pipeline_name, jobs_root, manifest_path, job_id
                                )
                            elif recovery_state == "production_recovery_running":
                                # Reclaim only a stale lease; never mistake a live attempt for a second failure.
                                stale_claim = await asyncio.to_thread(
                                    multibot_bridge.claim_standalone_quota_recovery,
                                    CREATOR_ID, job_id, 900,
                                )
                                if stale_claim.get("claimed"):
                                    job["overall_status"] = "production_failed_retained"
                                    job["recovery_state"] = "production_failed_retained"
                                    job["recovery_note"] = (
                                        "The second recovery process ended before stage verification. "
                                        "The stale work lease was reclaimed; Creator notification and safe cleanup are pending."
                                    )
                                    if pipeline_name == "standard":
                                        from pipeline.state import save_job
                                        await asyncio.to_thread(save_job, job)
                                    else:
                                        recovery_pipeline = __import__(
                                            {"how": "pipeline.how_pipeline", "whatif": "pipeline.whatif_pipeline", "why": "pipeline.why_pipeline"}[pipeline_name],
                                            fromlist=["save_job"],
                                        )
                                        await asyncio.to_thread(recovery_pipeline.save_job, job)
                                    await asyncio.to_thread(
                                        multibot_bridge.set_standalone_quota_status,
                                        job_id, "failed", CREATOR_ID
                                    )
                                    await _archive_twice_failed_job(
                                        application, pipeline_name, jobs_root, manifest_path, job_id
                                    )
                            continue
                        retry_after = job.get("production_recovery_retry_after")
                        if retry_after and attempts == 0:
                            try:
                                if datetime.now(timezone.utc) < datetime.fromisoformat(retry_after):
                                    continue
                            except (TypeError, ValueError):
                                continue

                        claim = await asyncio.to_thread(
                            multibot_bridge.claim_standalone_quota_recovery,
                            CREATOR_ID, job_id, 900,
                        )
                        if not claim.get("claimed"):
                            continue
                        attempts += 1
                        job["production_recovery_attempts"] = attempts
                        job["production_recovery_last_attempt"] = datetime.now(timezone.utc).isoformat()
                        job["overall_status"] = "production_recovering"
                        job["recovery_state"] = "production_recovery_running"
                        job["recovery_note"] = (
                            "Mythveil automatically resumed this already-approved job from its saved stage state. "
                            "The approved script and completed assets are preserved; no new Creator approval is required."
                        )
                        if pipeline_name == "standard":
                            from pipeline.state import save_job
                            await asyncio.to_thread(save_job, job)
                        else:
                            pipeline = __import__(
                                {"how": "pipeline.how_pipeline", "whatif": "pipeline.whatif_pipeline", "why": "pipeline.why_pipeline"}[pipeline_name],
                                fromlist=["save_job"],
                            )
                            await asyncio.to_thread(pipeline.save_job, job)

                        heartbeat = asyncio.create_task(
                            standalone_quota_heartbeat(job_id, CREATOR_ID)
                        )
                        lock_handle = None
                        try:
                            def acquire_lock():
                                from model_queue import model_queue_lock
                                handle = model_queue_lock("production:video", timeout=21600, job_id=job_id)
                                handle.__enter__()
                                return handle
                            lock_handle = await asyncio.to_thread(acquire_lock)
                            if not production_access_allowed():
                                raise PermissionError("Admin paused production or Guardian opened a blocking incident.")
                            if pipeline_name == "standard":
                                cli = str(root / "production_cli.py")
                                await asyncio.to_thread(run_production_cli, cli, job_id, root)
                                verified = await asyncio.to_thread(__import__(
                                    "pipeline.state", fromlist=["load_job"]
                                ).load_job, job_id)
                                if ((verified.get("stages") or {}).get("render") or {}).get("status") != "complete":
                                    raise RuntimeError("Standard production returned without a verified completed render stage.")
                                await asyncio.to_thread(
                                    multibot_bridge.set_standalone_quota_status,
                                    job_id, "completed", CREATOR_ID
                                )
                            else:
                                pipeline = __import__(
                                    {"how": "pipeline.how_pipeline", "whatif": "pipeline.whatif_pipeline", "why": "pipeline.why_pipeline"}[pipeline_name],
                                    fromlist=["render_job", "load_job"],
                                )
                                await asyncio.to_thread(pipeline.render_job, job_id)
                                verified = await asyncio.to_thread(pipeline.load_job, job_id)
                                if ((verified.get("stages") or {}).get("render") or {}).get("status") != "complete":
                                    raise RuntimeError("OSATURA workflow returned without a verified completed render stage.")
                                await _deliver_recovered_workflow_review(
                                    application, pipeline_name, job_id
                                )
                                await asyncio.to_thread(
                                    multibot_bridge.set_standalone_quota_activity,
                                    job_id, False, CREATOR_ID
                                )
                            print("AUTOMATIC APPROVED PRODUCTION RECOVERY COMPLETE:",
                                  CREATOR_ID, pipeline_name, job_id, flush=True)
                        except Exception as exc:
                            delay = min(7200, 300 * (2 ** min(attempts - 1, 4)))
                            current = json.loads(manifest_path.read_text(encoding="utf-8"))
                            current["overall_status"] = "production_failed_retained"
                            current["recovery_state"] = "production_failed_retained"
                            for failed_stage_name in (
                                ("images", "audio_captions", "render")
                                if pipeline_name == "standard" else ("audio", "render")
                            ):
                                failed_stage = (current.get("stages") or {}).get(failed_stage_name) or {}
                                if failed_stage.get("status") == "running":
                                    failed_stage["status"] = "failed"
                                    failed_stage["updated_at"] = datetime.now(timezone.utc).isoformat()
                                    failed_stage["detail"] = (
                                        "Automatic recovery attempt stopped before stage verification; "
                                        "retry from retained assets."
                                    )
                            current["production_recovery_retry_after"] = (
                                datetime.fromtimestamp(
                                    datetime.now(timezone.utc).timestamp() + delay,
                                    tz=timezone.utc,
                                ).isoformat()
                            )
                            current["recovery_note"] = (
                                "Automatic recovery attempt failed. The approved script and completed stage assets remain intact. "
                                + ("This was the first failed recovery; the job is deferred behind all untouched queued work."
                                   if attempts == 1 else
                                   "This was the second failed recovery; Creator notification and safe job cleanup are pending.")
                            )
                            if attempts == 1:
                                current.pop("production_recovery_retry_after", None)
                            if pipeline_name == "standard":
                                from pipeline.state import save_job
                                await asyncio.to_thread(save_job, current)
                            else:
                                await asyncio.to_thread(pipeline.save_job, current)
                            await asyncio.to_thread(
                                multibot_bridge.set_standalone_quota_status,
                                job_id, "failed", CREATOR_ID
                            )
                            try:
                                await asyncio.to_thread(
                                    report_creator_problem,
                                    "video_production_recovery",
                                    "Automatic approved-video recovery attempt failed; saved stages retained.",
                                    exc, job_id,
                                )
                            except Exception as incident_error:
                                print("Automatic recovery Guardian report failed:",
                                      type(incident_error).__name__, str(incident_error)[:180], flush=True)
                            if attempts >= 2:
                                await _archive_twice_failed_job(application, pipeline_name, jobs_root, manifest_path, job_id)
                            print("AUTOMATIC PRODUCTION RECOVERY ATTEMPT FAILED:",
                                  CREATOR_ID, pipeline_name, job_id, "attempt", attempts,
                                  type(exc).__name__, str(exc)[:300], flush=True)
                        finally:
                            heartbeat.cancel()
                            try:
                                await heartbeat
                            except asyncio.CancelledError:
                                pass
                            if lock_handle is not None:
                                await asyncio.to_thread(lock_handle.__exit__, None, None, None)
                        handled = True
                        break
                    except asyncio.CancelledError:
                        raise
                    except Exception as scan_error:
                        print("Production recovery scan skipped:", job_id,
                              type(scan_error).__name__, str(scan_error)[:180], flush=True)
                        continue
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print("Creator production recovery loop error:", CREATOR_ID,
                  type(exc).__name__, str(exc)[:250], flush=True)
        await asyncio.sleep(45)


async def creator_script_recovery_loop(application):
    """Retry incomplete Creator scripts in-place without bypassing Admin or approval gates."""
    from pipeline.state import load_job, save_job
    from pipeline import how_pipeline, whatif_pipeline, why_pipeline
    roots = (
        ("standard", Path.home() / "Mythveil" / "engine" / "jobs"),
        ("how", Path.home() / "Mythveil" / "engine" / "how_jobs"),
        ("whatif", Path.home() / "Mythveil" / "engine" / "whatif_jobs"),
        ("why", Path.home() / "Mythveil" / "engine" / "why_jobs"),
    )
    while True:
        try:
            if production_access_allowed():
                for pipeline_name, jobs_root in roots:
                    if not jobs_root.is_dir():
                        continue
                    for manifest_path in sorted(jobs_root.glob("*/job.json")):
                        try:
                            job = json.loads(manifest_path.read_text(encoding="utf-8"))
                            if job.get("creator_id") != CREATOR_ID:
                                continue
                            if pipeline_name == "standard":
                                # Fail closed: background recovery must never invent
                                # an idea approval or generate a script for an unchosen idea.
                                idea_approval = (job.get("approvals") or {}).get("idea")
                                idea_is_approved = (
                                    idea_approval is True
                                    or (isinstance(idea_approval, dict)
                                        and idea_approval.get("approved") is True)
                                )
                                if not idea_is_approved:
                                    continue
                            if job.get("approvals", {}).get("script"):
                                continue
                            stage_status = (job.get("stages") or {}).get("script", {}).get("status")
                            recovery_state = job.get("recovery_state")
                            delivery_outputs = job.get("outputs") or {}
                            delivery_status = delivery_outputs.get("script_review_delivery_status")
                            sending_stale = False
                            if delivery_status == "sending":
                                try:
                                    started = datetime.fromisoformat(
                                        delivery_outputs.get("script_review_delivery_started_at")
                                    )
                                    sending_stale = (
                                        datetime.now(timezone.utc) - started
                                    ).total_seconds() >= 600
                                except (TypeError, ValueError):
                                    sending_stale = True
                            if (stage_status in ("complete", "awaiting_approval")
                                    and (delivery_status == "pending" or sending_stale
                                         or (recovery_state == "script_review_delivery_pending"
                                             and delivery_status != "sending"))):
                                pending_job_id = str(job.get("job_id") or manifest_path.parent.name)
                                try:
                                    await asyncio.to_thread(
                                        multibot_bridge.reserve_standalone_quota,
                                        CREATOR_ID, pending_job_id
                                    )
                                    await asyncio.to_thread(
                                        multibot_bridge.set_standalone_quota_activity,
                                        pending_job_id, False, CREATOR_ID
                                    )
                                    await _deliver_creator_script_review(
                                        application.bot, pipeline_name, pending_job_id
                                    )
                                    print("CREATOR SCRIPT REVIEW DELIVERY RECOVERED:",
                                          CREATOR_ID, pending_job_id, flush=True)
                                except Exception as delivery_error:
                                    print("CREATOR SCRIPT REVIEW DELIVERY STILL PENDING:",
                                          CREATOR_ID, pending_job_id,
                                          type(delivery_error).__name__,
                                          str(delivery_error)[:180], flush=True)
                                continue
                            if stage_status in ("awaiting_approval", "approved"):
                                continue
                            if stage_status == "complete" and recovery_state not in (
                                "script_quota_reservation_retryable", "script_review_delivery_pending"
                            ):
                                continue
                            # Failed jobs are retryable only when their explicit
                            # recovery_state above identifies an incomplete script.
                            # This recovers jobs whose finalizer changed overall_status
                            # to "failed" while retaining script_failed_retained.
                            if job.get("overall_status") not in ("retryable", "retrying_script", "failed"):
                                continue
                            if job.get("recovery_state") not in (
                                "script_generation_retryable", "script_failed_retained",
                                "research_retryable", "script_import_retryable",
                                "script_quota_reservation_retryable", "script_review_delivery_pending"
                            ):
                                continue
                            attempts = int(job.get("script_recovery_attempts", 0) or 0)
                            last_attempt = job.get("script_recovery_last_attempt")
                            if job.get("overall_status") == "retrying_script" and last_attempt:
                                try:
                                    age = (datetime.now(timezone.utc) -
                                           datetime.fromisoformat(last_attempt)).total_seconds()
                                    if age < 600:
                                        continue
                                except (TypeError, ValueError):
                                    continue
                            retry_after = job.get("script_recovery_retry_after")
                            if retry_after:
                                try:
                                    if datetime.now(timezone.utc) < datetime.fromisoformat(retry_after):
                                        continue
                                except (TypeError, ValueError):
                                    continue
                            job_id = str(job.get("job_id") or manifest_path.parent.name)
                            chat_id = job.get("telegram_chat_id")
                            if not chat_id:
                                continue

                            # Re-reservation rechecks Admin mode, Creator authorization,
                            # incidents and quota. A blocked reservation is not an attempt.
                            await asyncio.to_thread(
                                multibot_bridge.reserve_standalone_quota, CREATOR_ID, job_id
                            )
                            attempts += 1
                            job["script_recovery_attempts"] = attempts
                            job["script_recovery_last_attempt"] = datetime.now(timezone.utc).isoformat()
                            job["overall_status"] = "retrying_script"
                            job["recovery_note"] = (
                                "Automatically retrying script generation in the original job. "
                                "The source idea, completed research and approvals are preserved."
                            )
                            if pipeline_name == "standard":
                                save_job(job)
                            else:
                                from pipeline import how_pipeline, whatif_pipeline, why_pipeline
                                {"how": how_pipeline, "whatif": whatif_pipeline, "why": why_pipeline}[pipeline_name].save_job(job)

                            phase = pipeline_name + "_script_recovery"
                            await asyncio.to_thread(
                                multibot_bridge.set_standalone_quota_activity,
                                job_id, True, CREATOR_ID, phase
                            )
                            try:
                                if pipeline_name == "how":
                                    from pipeline import how_pipeline
                                    await tracked_creator_to_thread(
                                        phase, how_pipeline.prepare_job, job_id, job["question"],
                                        _explicit_retry=True
                                    )
                                    await asyncio.to_thread(
                                        multibot_bridge.set_standalone_quota_activity,
                                        job_id, False, CREATOR_ID
                                    )
                                    await _deliver_creator_script_review(application.bot, "how", job_id)
                                elif pipeline_name == "whatif":
                                    from pipeline import whatif_pipeline
                                    await tracked_creator_to_thread(
                                        phase, whatif_pipeline.prepare_job, job_id, job["question"],
                                        _explicit_retry=True
                                    )
                                    await asyncio.to_thread(
                                        multibot_bridge.set_standalone_quota_activity,
                                        job_id, False, CREATOR_ID
                                    )
                                    await _deliver_creator_script_review(application.bot, "whatif", job_id)
                                elif pipeline_name == "why":
                                    from pipeline import why_pipeline
                                    await tracked_creator_to_thread(
                                        phase, why_pipeline.prepare_job, job_id, job["question"],
                                        _explicit_retry=True
                                    )
                                    await asyncio.to_thread(
                                        multibot_bridge.set_standalone_quota_activity,
                                        job_id, False, CREATOR_ID
                                    )
                                    await _deliver_creator_script_review(application.bot, "why", job_id)
                                else:
                                    from intelligence import write_job_script
                                    from pipeline.production import validate_script
                                    current = await asyncio.to_thread(load_job, job_id)
                                    if current.get("source_type") == "creator_ready_script":
                                        # A supplied script is never replaced by AI generation.
                                        # Reuse the exact received package and validate it again.
                                        source_name = (current.get("outputs") or {}).get("source_script_name")
                                        source_path = Path(INBOX) / str(source_name or "")
                                        target_script = job_dir(job_id) / "script" / "script.json"
                                        if (source_name and not source_path.is_symlink()
                                                and source_path.is_file()
                                                and source_path.parent.resolve() == Path(INBOX).resolve()):
                                            supplied = json.loads(source_path.read_text(encoding="utf-8"))
                                            temporary_script = target_script.with_suffix(".json.tmp")
                                            temporary_script.write_text(
                                                json.dumps(supplied, ensure_ascii=False, indent=2) + "\n",
                                                encoding="utf-8"
                                            )
                                            temporary_script.replace(target_script)
                                        elif not target_script.is_file() or target_script.is_symlink():
                                            raise FileNotFoundError("Original Creator-supplied script package and saved copy are unavailable.")
                                    elif current.get("stages", {}).get("script", {}).get("status") != "complete":
                                        await tracked_creator_to_thread(phase, write_job_script, job_id)
                                    script = await asyncio.to_thread(validate_script, job_id)
                                    current = await asyncio.to_thread(load_job, job_id)
                                    current["overall_status"] = "awaiting_script_approval"
                                    current["recovery_state"] = "script_ready_for_creator_review"
                                    current["retryable_error"] = None
                                    await asyncio.to_thread(save_job, current)
                                    await asyncio.to_thread(
                                        multibot_bridge.set_standalone_quota_activity,
                                        job_id, False, CREATOR_ID
                                    )
                                    await _deliver_creator_script_review(application.bot, "standard", job_id)
                                print("CREATOR SCRIPT RECOVERY COMPLETE:", CREATOR_ID, job_id, flush=True)
                            except Exception as exc:
                                detail = type(exc).__name__ + ": " + str(exc)[:500]
                                try:
                                    current = (await asyncio.to_thread(load_job, job_id)
                                               if pipeline_name == "standard" else
                                               {"how": how_pipeline, "whatif": whatif_pipeline, "why": why_pipeline}[pipeline_name].load_job(job_id))
                                    current_stage = (current.get("stages") or {}).get("script", {}).get("status")
                                    if current_stage not in ("complete", "awaiting_approval", "approved"):
                                        current["overall_status"] = "retryable"
                                        current["retryable_error"] = detail
                                        current["recovery_state"] = "script_generation_retryable"
                                        retry_delay = min(3600, 300 * (2 ** min(max(attempts - 1, 0), 4)))
                                        current["script_recovery_retry_after"] = (
                                            datetime.fromtimestamp(
                                                datetime.now(timezone.utc).timestamp() + retry_delay,
                                                tz=timezone.utc
                                            ).isoformat()
                                        )
                                        current["recovery_note"] = (
                                            "Automatic retry attempt failed. The original job and saved research remain; "
                                            "the next bounded retry will occur after cooldown if Admin access and quota permit."
                                        )
                                        if pipeline_name == "standard":
                                            await asyncio.to_thread(save_job, current)
                                        else:
                                            await asyncio.to_thread(
                                                {"how": how_pipeline, "whatif": whatif_pipeline, "why": why_pipeline}[pipeline_name].save_job,
                                                current
                                            )
                                        await asyncio.to_thread(
                                            multibot_bridge.set_standalone_quota_status,
                                            job_id, "failed", CREATOR_ID
                                        )
                                    else:
                                        current.setdefault("outputs", {})["script_review_delivery_status"] = "pending"
                                        current.setdefault("outputs", {})["script_review_delivery_error"] = detail
                                        current["recovery_state"] = "script_review_delivery_pending"
                                        if pipeline_name == "standard":
                                            await asyncio.to_thread(save_job, current)
                                        else:
                                            await asyncio.to_thread(
                                                {"how": how_pipeline, "whatif": whatif_pipeline, "why": why_pipeline}[pipeline_name].save_job,
                                                current
                                            )
                                        await asyncio.to_thread(
                                            multibot_bridge.set_standalone_quota_activity,
                                            job_id, False, CREATOR_ID
                                        )
                                except Exception as recovery_error:
                                    print("Creator script recovery state update failed:", job_id,
                                          type(recovery_error).__name__, str(recovery_error)[:180], flush=True)
                                print("CREATOR SCRIPT RECOVERY RETRY FAILED:", CREATOR_ID, job_id,
                                      detail, flush=True)
                            # One job per cycle prevents concurrent provider bursts.
                            break
                        except (OSError, ValueError, TypeError, KeyError) as scan_error:
                            print("Creator script recovery scan skipped:", manifest_path,
                                  type(scan_error).__name__, str(scan_error)[:140], flush=True)
                            continue
                    else:
                        continue
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print("Creator script recovery loop error:", CREATOR_ID,
                  type(exc).__name__, str(exc)[:250], flush=True)
        await asyncio.sleep(90)


async def creator_review_delivery_loop(application):
    while True:
        try:
            delivered, skipped, errors = await _deliver_pending_review_videos(
                application.bot
            )
            for job_id in delivered:
                print(
                    "AUTOMATIC REVIEW DELIVERY COMPLETE:",
                    CREATOR_ID, job_id, flush=True
                )
            for error in errors:
                print(
                    "AUTOMATIC REVIEW DELIVERY ERROR:",
                    CREATOR_ID, error, flush=True
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(
                "Creator review delivery loop error:",
                CREATOR_ID, repr(exc), flush=True
            )

        try:
            engine_root = str(Path.home() / "Mythveil" / "engine")
            if engine_root not in sys.path:
                sys.path.insert(0, engine_root)
            from pipeline.retention import (
                process_retention_jobs, mark_retention_notice_sent,
                mark_retention_notice_failed
            )
            notices = await asyncio.to_thread(
                process_retention_jobs, CREATOR_ID
            )
            for notice in notices:
                try:
                    await application.bot.send_message(
                        chat_id=int(notice["chat_id"]),
                        text=(
                            "Mythveil local video retention notice\n"
                            "The local MP4 for \"" + notice["title"] +
                            "\" has been deleted after its 60-second retention "
                            "period. Your previously delivered Telegram copy "
                            "and job records are unchanged."
                        ),
                    )
                    await asyncio.to_thread(
                        mark_retention_notice_sent, notice["job_id"]
                    )
                except Exception as exc:
                    permanent = type(exc).__name__ in {"Forbidden", "BadRequest"}
                    try:
                        await asyncio.to_thread(
                            mark_retention_notice_failed,
                            notice["job_id"],
                            type(exc).__name__ + ": " + str(exc)[:180],
                            permanent,
                        )
                    except Exception as state_error:
                        print(
                            "RETENTION NOTICE STATE ERROR:",
                            CREATOR_ID, notice["job_id"],
                            type(state_error).__name__, flush=True
                        )
                    print(
                        "RETENTION NOTICE BLOCKED:" if permanent
                        else "RETENTION NOTICE DEFERRED:",
                        CREATOR_ID, notice["job_id"],
                        type(exc).__name__, flush=True
                    )
        except Exception as exc:
            print(
                "Creator retention loop error:",
                CREATOR_ID, repr(exc), flush=True
            )

        await asyncio.sleep(15)


async def deliver_pending_reviews(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        await update.effective_message.reply_text("Not authorised.")
        return

    delivered, skipped, errors = await _deliver_pending_review_videos(context.bot)

    lines = ["Pending review delivery finished."]
    lines.append("Delivered: " + (", ".join(delivered) if delivered else "none"))
    if skipped:
        lines.append("Skipped: " + "; ".join(skipped))
    if errors:
        lines.append("Errors: " + " | ".join(errors))
    await update.effective_message.reply_text("\n".join(lines))


async def standalone_video_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    await q.answer()
    _, decision, job_id = q.data.split(":", 2)
    if not owns_job(job_id):
        await q.answer("This job does not belong to this Creator Bot.", show_alert=True)
        return
    if decision != "approve":
        return
    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        sys.path.insert(0, engine_root)
        from pipeline.state import set_stage, load_job
        from pipeline.delivery import select_final_video
        from pipeline.approvals import approve

        job = load_job(job_id)
        if job.get("overall_status") == "cancelled":
            raise PermissionError("This job has been cancelled.")
        if job.get("stages", {}).get("video_review", {}).get("status") != "waiting":
            raise PermissionError("This job is not awaiting final video review.")
        select_final_video(job_id)
        set_stage(job_id, "video_review", "complete", "Creator confirmed final MP4 review.")
        approve(job_id, "finished_video", approved_by="creator")
        await q.edit_message_reply_markup(reply_markup=None)
        from youtube_api import youtube_available
        if youtube_available(load_job(job_id).get("creator_id")):
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton("Approve private YouTube upload", callback_data="mupload:approve:" + job_id)
            ]])
            await q.message.reply_text(
                "Final video approved. YouTube is connected. Private upload needs separate approval.",
                reply_markup=keyboard
            )
        else:
            from pipeline.delivery import deliver_to_telegram
            await tracked_creator_to_thread(
                "telegram_delivery", deliver_to_telegram, job_id, q.message.chat_id
            )
            await q.message.reply_text(
                "Final video approved. YouTube is unavailable or not authorized. "
                "The MP4 and YouTube, Instagram, and TikTok metadata have been delivered. "
                "You can publish them manually."
            )
    except Exception as exc:
        await q.message.reply_text("Final video approval failed: " + str(exc)[:500])
async def standalone_upload_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    await q.answer()
    _, decision, job_id = q.data.split(":", 2)
    if not owns_job(job_id):
        await q.answer("This job does not belong to this Creator Bot.", show_alert=True)
        return
    if decision != "approve":
        return
    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        sys.path.insert(0, engine_root)
        from pipeline.state import load_job, save_job, now
        from pipeline.approvals import approve, is_approved
        from pipeline.delivery import get_youtube_upload_limit, mark_youtube_upload_limited, deliver_to_telegram

        job = load_job(job_id)
        if job.get("overall_status") == "cancelled":
            raise PermissionError("This job has been cancelled.")
        if job.get("stages", {}).get("video_review", {}).get("status") != "complete":
            raise PermissionError("Final MP4 review must be completed before private upload.")
        if not is_approved(job_id, "finished_video"):
            raise PermissionError("Finished-video approval is required before private upload.")
        if is_approved(job_id, "private_upload"):
            raise PermissionError("Private upload was already approved. Check YouTube status; no retry is allowed.")
        private_status = job.get("stages", {}).get("private_upload", {}).get("status")
        if private_status in {"running", "uploading", "pending"}:
            raise PermissionError("A private upload may already be in progress. Check YouTube status; do not retry.")
        if private_status == "complete" or job.get("outputs", {}).get("youtube_video_id"):
            raise PermissionError("A private upload is already recorded. Check YouTube status; do not retry.")
        existing_limit = get_youtube_upload_limit(CREATOR_ID)
        if existing_limit:
            await q.edit_message_reply_markup(reply_markup=None)
            await tracked_creator_to_thread(
                "telegram_delivery", deliver_to_telegram, job_id, q.message.chat_id
            )
            await q.message.reply_text(
                "Your video package has been delivered. YouTube private upload remains paused "
                "because this Creator account reached its upload limit. No public release was started."
            )
            return

        approve(job_id, "private_upload", approved_by="creator")
        # Persist an in-progress lock before starting the external upload.
        locked_job = load_job(job_id)
        locked_job.setdefault("stages", {}).setdefault("private_upload", {})["status"] = "running"
        locked_job["stages"]["private_upload"]["updated_at"] = now()
        locked_job["stages"]["private_upload"]["detail"] = (
            "Private upload command started. If interrupted, verify YouTube status before any retry."
        )
        save_job(locked_job)

        cli = str(Path(engine_root) / "production_cli.py")
        result = await tracked_creator_to_thread(
            "private_upload", subprocess.run,
            [sys.executable, cli, "upload-private", job_id],
            cwd=engine_root, capture_output=True, text=True,
            timeout=900, check=True
        )
        job_after = load_job(job_id)
        private_stage = job_after.get("stages", {}).get("private_upload", {})
        privacy = job_after.get("outputs", {}).get("youtube_privacy_status")
        if private_stage.get("status") != "complete" or privacy != "private":
            raise RuntimeError("Private upload status was not confirmed. Public release remains locked.")

        await q.edit_message_reply_markup(reply_markup=None)
        from pipeline.delivery import deliver_to_telegram
        await tracked_creator_to_thread(
                "telegram_delivery", deliver_to_telegram, job_id, q.message.chat_id
            )
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Approve public release", callback_data="mrelease:approve:" + job_id)
        ]])
        await q.message.reply_text(
            "Private upload command completed. Verify the private status before public release.\n" +
            result.stdout[-1200:],
            reply_markup=keyboard
        )
    except Exception as exc:
        details = []
        if isinstance(exc, subprocess.CalledProcessError):
            if exc.stderr:
                details.append(str(exc.stderr))
            if exc.stdout:
                details.append(str(exc.stdout))
        if not details:
            details.append(str(exc))

        detail = "\n".join(details)
        detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
        detail = re.sub(r"https://[^\s\"]+", "[UPLOAD_URL_REDACTED]", detail)
        detail = detail[-2500:]

        if "uploadLimitExceeded" in detail:
            try:
                lock = mark_youtube_upload_limited(CREATOR_ID, job_id, detail)
                blocked_job = load_job(job_id)
                blocked_outputs = blocked_job.setdefault("outputs", {})
                blocked_outputs["youtube_upload_blocked"] = {
                    "reason": "uploadLimitExceeded",
                    "blocked_at": lock["blocked_at"],
                    "creator_lock": True
                }
                blocked_job["overall_status"] = "waiting_for_youtube_upload_access"
                blocked_job.setdefault("stages", {})["private_upload"] = {
                    "status": "blocked",
                    "updated_at": now(),
                    "detail": "YouTube account upload limit reached. Upload approval remains recorded; verify account access and YouTube status before any manual recovery."
                }
                save_job(blocked_job)
                await q.edit_message_reply_markup(reply_markup=None)
                delivery_result = await tracked_creator_to_thread(
                    "telegram_delivery", deliver_to_telegram,
                    job_id, q.message.chat_id
                )
                await q.message.reply_text(
                    "YouTube private upload limit is full. Your MP4, YouTube metadata, "
                    "TikTok caption, and Instagram caption were delivered. This is an account "
                    "limit, not a production error. No automatic upload retry or public release "
                    "was started.\n"
                    + str(delivery_result)
                )
                return
            except Exception as delivery_error:
                await q.message.reply_text(
                    "YouTube upload limit detected and the creator lock was saved, "
                    "but Telegram delivery needs attention: " + str(delivery_error)[:500]
                )
                return

        incident_id = None
        try:
            incident_id = report_creator_problem(
                "private_youtube_upload", "Private YouTube upload failed.", exc,
                job_id=job_id
            )
        except Exception as incident_error:
            print("Private upload incident could not be queued:",
                  type(incident_error).__name__, str(incident_error)[:200],
                  flush=True)
        await q.message.reply_text(
            creator_problem_message("private YouTube upload")
            if incident_id else
            "Problem occurred during private YouTube upload. Admin notification could not be confirmed."
        )

async def recover_private_upload(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    await q.answer()
    import fcntl
    job_id = ""
    lock_handle = None
    try:
        _, action, job_id = q.data.split(":", 2)
        if action != "upload" or not owns_job(job_id):
            raise PermissionError("This recovery request does not belong to this Creator Bot.")

        engine_root = str(Path.home() / "Mythveil" / "engine")
        if engine_root not in sys.path:
            sys.path.insert(0, engine_root)

        from pipeline.state import load_job, save_job, now
        from pipeline.approvals import is_approved
        from pipeline.delivery import (
            get_youtube_upload_limit, mark_youtube_upload_limited,
            select_final_video
        )
        from youtube_api import _creator_credentials

        if not production_access_allowed():
            raise PermissionError("Admin production authorization is unavailable or disabled.")

        # Verify Admin YouTube authorization and Creator OAuth credentials.
        _creator_credentials(CREATOR_ID)

        # Serialize recovery with normal production across processes.
        lock_path = Path(engine_root) / "production_global.lock"

        def acquire_recovery_lock():
            handle = open(lock_path, "a+")
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            return handle

        lock_handle = await asyncio.to_thread(acquire_recovery_lock)

        job = load_job(job_id)
        if job.get("creator_id") != CREATOR_ID:
            raise PermissionError("Creator ownership check failed.")
        if job.get("overall_status") == "cancelled":
            raise PermissionError("This job has been cancelled.")
        if job.get("stages", {}).get("video_review", {}).get("status") != "complete":
            raise PermissionError("Completed video review is required.")
        if not is_approved(job_id, "finished_video"):
            raise PermissionError("Finished-video approval is missing.")
        if not is_approved(job_id, "private_upload"):
            raise PermissionError("The original private-upload approval is missing.")

        outputs = job.get("outputs", {})
        blocked = outputs.get("youtube_upload_blocked", {})
        if not isinstance(blocked, dict) or blocked.get("reason") != "uploadLimitExceeded":
            raise PermissionError("This is not a confirmed YouTube upload-limit failure.")
        if outputs.get("youtube_video_id") or outputs.get("youtube_privacy_status"):
            raise PermissionError("A YouTube upload may already exist. Check YouTube Studio; no retry is allowed.")
        private_stage = job.get("stages", {}).get("private_upload", {}).get("status")
        if private_stage not in {"blocked", "waiting"}:
            raise PermissionError("This job is not in the expected upload-limit recovery state.")
        if get_youtube_upload_limit(CREATOR_ID):
            raise PermissionError("The Creator account upload-limit lock is still active.")

        # Validate the final MP4 before locking the job for the external call.
        select_final_video(job_id)

        job.setdefault("stages", {}).setdefault("private_upload", {})["status"] = "running"
        job["stages"]["private_upload"]["updated_at"] = now()
        job["stages"]["private_upload"]["detail"] = (
            "Creator manually confirmed YouTube upload access and initiated recovery. "
            "If interrupted, verify YouTube Studio before any further attempt."
        )
        save_job(job)

        cli = str(Path(engine_root) / "production_cli.py")
        result = await tracked_creator_to_thread(
            "private_upload", subprocess.run,
            [sys.executable, cli, "upload-private", job_id],
            cwd=engine_root, capture_output=True, text=True,
            timeout=900, check=True
        )

        completed = load_job(job_id)
        completed_stage = completed.get("stages", {}).get("private_upload", {})
        completed_outputs = completed.get("outputs", {})
        if (
            completed_stage.get("status") != "complete"
            or not completed_outputs.get("youtube_video_id")
            or completed_outputs.get("youtube_privacy_status") != "private"
        ):
            raise RuntimeError(
                "YouTube private upload was not fully confirmed. Check YouTube Studio; do not retry."
            )

        await q.edit_message_reply_markup(reply_markup=None)
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton(
                "Approve public release",
                callback_data="mrelease:approve:" + job_id
            )
        ]])
        await q.message.reply_text(
            "Private YouTube upload recovered and confirmed as PRIVATE. "
            "No public release has occurred. Public release still requires your separate approval.\n"
            + result.stdout[-900:],
            reply_markup=keyboard
        )

    except Exception as exc:
        detail = str(exc)
        if isinstance(exc, subprocess.CalledProcessError):
            detail = (exc.stderr or "") + "\n" + (exc.stdout or "")
        detail = re.sub(r"(?i)Bearer\s+\S+", "Bearer [REDACTED]", detail)
        detail = re.sub(r"https://\S+", "[UPLOAD_URL_REDACTED]", detail)[-1800:]

        try:
            if job_id and "uploadLimitExceeded" in detail:
                lock = mark_youtube_upload_limited(CREATOR_ID, job_id, detail)
                failed_job = load_job(job_id)
                failed_job["overall_status"] = "waiting_for_youtube_upload_access"
                failed_job.setdefault("outputs", {})["youtube_upload_blocked"] = {
                    "reason": "uploadLimitExceeded",
                    "blocked_at": lock["blocked_at"],
                    "creator_lock": True
                }
                failed_job.setdefault("stages", {})["private_upload"] = {
                    "status": "blocked",
                    "updated_at": now(),
                    "detail": "YouTube upload limit remains active. No automatic retry."
                }
                save_job(failed_job)
            elif job_id:
                failed_job = load_job(job_id)
                failed_job.setdefault("stages", {}).setdefault("private_upload", {})["detail"] = (
                    "Recovery command did not confirm completion. Verify YouTube Studio before any retry. "
                    + type(exc).__name__
                )
                save_job(failed_job)
        except Exception:
            pass

        incident_id = None
        try:
            incident_id = report_creator_problem(
                "private_upload_recovery", "Private upload recovery failed.", exc,
                job_id=job_id or "private_upload_recovery"
            )
        except Exception as incident_error:
            print("Upload recovery incident could not be queued:",
                  type(incident_error).__name__, str(incident_error)[:200],
                  flush=True)
        await q.message.reply_text(
            creator_problem_message("private-upload recovery")
            if incident_id else
            "Problem occurred during private-upload recovery. Admin notification could not be confirmed."
        )

    finally:
        if lock_handle is not None:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
            lock_handle.close()

async def standalone_public_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    await q.answer()
    _, decision, job_id = q.data.split(":", 2)
    if not owns_job(job_id):
        await q.answer("This job does not belong to this Creator Bot.", show_alert=True)
        return
    if decision != "approve":
        return
    try:
        engine_root = str(Path.home() / "Mythveil" / "engine")
        sys.path.insert(0, engine_root)
        from pipeline.state import load_job
        from pipeline.approvals import approve, is_approved
        from pipeline.distribution import publish_youtube_public

        job = load_job(job_id)
        if job.get("overall_status") == "cancelled":
            raise PermissionError("This job has been cancelled.")
        outputs = job.get("outputs", {})
        stages = job.get("stages", {})
        if not outputs.get("youtube_video_id") or outputs.get("youtube_privacy_status") != "private":
            raise PermissionError("A verified private YouTube upload is required before public release.")
        if stages.get("private_upload", {}).get("status") != "complete":
            raise PermissionError("Private upload must be confirmed complete before public release.")
        if is_approved(job_id, "public_release"):
            raise PermissionError("Public release was already approved. Check YouTube status; do not repeat the action.")
        approve(job_id, "public_release", approved_by="creator")
        result = await tracked_creator_to_thread(
            "public_release", publish_youtube_public, job_id
        )
        await q.edit_message_reply_markup(reply_markup=None)
        await q.message.reply_text(
            "YouTube public release confirmed.\n" + str(result)
        )
    except Exception as exc:
        incident_id = None
        try:
            incident_id = report_creator_problem(
                "public_release", "Public YouTube release failed.", exc,
                job_id=job_id
            )
        except Exception as incident_error:
            print("Public release incident could not be queued:",
                  type(incident_error).__name__, str(incident_error)[:200],
                  flush=True)
        await q.message.reply_text(
            creator_problem_message("public release")
            if incident_id else
            "Problem occurred during public release. Admin notification could not be confirmed."
        )

async def creator_application_error(update, context):
    """Log unexpected handler errors without terminating the polling process."""
    error = context.error
    print(
        "CREATOR HANDLER ERROR:",
        CREATOR_ID,
        type(error).__name__ if error else "UnknownError",
        str(error)[:500] if error else "No exception detail",
        flush=True
    )



def _idea_selection_keyboard(prefix, ideas, selected):
    selected = set(selected or [])
    rows = []
    for index, _idea in enumerate(ideas):
        marker = "✓ " if index in selected else "□ "
        rows.append([InlineKeyboardButton(
            marker + "Idea " + str(index + 1),
            callback_data=prefix + ":toggle:" + str(index)
        )])
    rows.append([InlineKeyboardButton(
        "Clear selection" if len(selected) == len(ideas) else "Select all",
        callback_data=prefix + ":all"
    )])
    rows.append([InlineKeyboardButton(
        "Start selected (" + str(len(selected)) + ")",
        callback_data=prefix + ":submit"
    )])
    return InlineKeyboardMarkup(rows)


async def _handle_idea_selection(update, context, prefix, start_job):
    q = update.callback_query
    if not allowed(update) or not production_access_allowed():
        await q.answer("Production is not authorized.", show_alert=True)
        return

    kind = "how" if prefix == "howidea" else "whatif"
    ideas = context.user_data.get(kind + "_ideas", [])
    if not isinstance(ideas, list) or not ideas:
        await q.answer("Idea selection expired. Run the command again.", show_alert=True)
        return
    selected_key = kind + "_idea_selection"
    selected = set(context.user_data.get(selected_key, []))
    data = q.data

    if data == prefix + ":all":
        selected = set() if len(selected) == len(ideas) else set(range(len(ideas)))
        context.user_data[selected_key] = sorted(selected)
        await q.answer("Selection updated.")
        await q.edit_message_reply_markup(
            reply_markup=_idea_selection_keyboard(prefix, ideas, selected)
        )
        return

    if data.startswith(prefix + ":toggle:"):
        try:
            index = int(data.rsplit(":", 1)[1])
        except (TypeError, ValueError):
            await q.answer("Invalid idea selection.", show_alert=True)
            return
        if not 0 <= index < len(ideas):
            await q.answer("Idea selection expired. Run the command again.", show_alert=True)
            return
        if index in selected:
            selected.remove(index)
        else:
            selected.add(index)
        context.user_data[selected_key] = sorted(selected)
        await q.answer("Selection updated.")
        await q.edit_message_reply_markup(
            reply_markup=_idea_selection_keyboard(prefix, ideas, selected)
        )
        return

    if data == prefix + ":submit":
        if not selected:
            await q.answer("Select at least one idea first.", show_alert=True)
            return
    else:
        # Compatibility for suggestion messages sent before multi-select was added.
        try:
            index = int(data.split(":", 1)[1])
        except (TypeError, ValueError):
            await q.answer("Unknown idea action.", show_alert=True)
            return
        if not 0 <= index < len(ideas):
            await q.answer("Idea selection expired. Run the command again.", show_alert=True)
            return
        selected = {index}

    questions = [str(ideas[index].get("title", "")).strip()
                 for index in sorted(selected)]
    questions = [question for question in questions if question]
    if not questions:
        await q.answer("No valid ideas were selected.", show_alert=True)
        return

    context.user_data.pop(selected_key, None)
    context.user_data.pop(kind + "_ideas", None)
    await q.answer("Submitting " + str(len(questions)) + " selected idea(s).")
    await q.edit_message_reply_markup(reply_markup=None)
    started = 0
    for question in questions:
        if await start_job(update, context, question):
            started += 1
    await q.message.reply_text(
        "Submitted " + str(started) + " of " + str(len(questions))
        + " selected " + ("How" if kind == "how" else "What If")
        + " idea(s). Each started idea has its own Admin quota reservation "
          "and follows the normal script/video approval gates."
    )


async def _how_start_job(update, context, question):
    """Reserve the shared Admin quota, then run the independent How research path."""
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if message is None or chat is None or user is None:
        return False
    if not allowed(update) or not production_access_allowed():
        await message.reply_text("I'm sorry, but How stories are temporarily unavailable. Please check /status or send /support and I'll help you.")
        return False

    special_config = special_creator_mode_config("how")
    if not special_config["enabled"]:
        await message.reply_text("The How special mode is disabled for this Creator account.")
        return False
    from pipeline.workflow_routing import special_workflow_generator
    from pipeline.special_renderer_registry import ensure_special_renderer_available
    generator_mode = special_workflow_generator("how")
    try:
        ensure_special_renderer_available("how", generator_mode)
    except RuntimeError:
        await message.reply_text(
            "How is configured to use " + str(generator_mode)
            + ", but that special-workflow renderer adapter is not installed and verified. "
              "No job or quota was created. Change this workflow's code-defined generator "
              "in pipeline.workflow_routing.SPECIAL_WORKFLOW_GENERATORS after its adapter is ready."
        )
        return False
    from pipeline import how_pipeline
    job_id = how_pipeline.new_job_id()
    reserved = False
    try:
        multibot_bridge.reserve_standalone_quota(CREATOR_ID, job_id)
        reserved = True
        how_pipeline.create_job(job_id, CREATOR_ID, question, chat.id, generator_mode=generator_mode)
        try:
            from idea_history import record_ideas
            record_ideas(
                CREATOR_ID, [{"title": question, "premise": question}],
                "how_direct", INBOX, status="submitted"
            )
        except Exception as history_error:
            print("How direct-topic history update failed:", type(history_error).__name__, str(history_error)[:180], flush=True)
        multibot_bridge.set_standalone_quota_activity(
            job_id, True, CREATOR_ID, "how_research_script"
        )
    except Exception as exc:
        if reserved:
            try:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
        await message.reply_text("How job could not be reserved: " + str(exc)[:350])
        return False

    try:
        await message.reply_text(
            "Thanks for your How question! I'm looking into reliable sources and shaping them into an engaging How explainer script.\n\n"
            "I'll send you the complete script to review. Video production will begin only after you approve it."
        )
    except Exception as notify_error:
        # Telegram notification failure must not prevent the already-reserved job
        # from entering its research/script task.
        print("How reservation notice delivery failed:", type(notify_error).__name__,
              str(notify_error)[:180], flush=True)

    async def research_task():
        heartbeat = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
        queue_message = None
        try:
            queue_message = await context.bot.send_message(
                chat_id=chat.id, text="How script queue registered. Checking the live writer position.\nJob: " + job_id
            )
        except Exception as notify_error:
            print("How queue notice unavailable; continuing:", type(notify_error).__name__, str(notify_error)[:180], flush=True)
        if queue_message is not None:
            asyncio.create_task(
                _creator_queue_status_monitor(context.bot, chat.id, job_id, "script", queue_message, "how")
            )
        try:
            generation_error = None
            for attempt in range(2):
                try:
                    if attempt == 0:
                        await tracked_creator_to_thread(
                            "how_research_script", how_pipeline.prepare_job, job_id, question
                        )
                    else:
                        # Reopen failed stages through the owner-scoped retry API;
                        # it reuses validated research and refuses approved scripts.
                        await tracked_creator_to_thread(
                            "how_research_script", how_pipeline.retry_job, job_id, CREATOR_ID
                        )
                    generation_error = None
                    break
                except Exception as exc:
                    generation_error = exc
                    if attempt == 0:
                        print("How script generation failed; retrying the same job with saved research:",
                              type(exc).__name__, str(exc)[:220], flush=True)
            if generation_error is not None:
                raise generation_error
            multibot_bridge.set_standalone_quota_activity(job_id, False, CREATOR_ID)
            try:
                await _deliver_creator_script_review(context.bot, "how", job_id)
            except Exception as delivery_error:
                print("how script is ready; Telegram review delivery remains pending:",
                      type(delivery_error).__name__, str(delivery_error)[:180], flush=True)
        except Exception as exc:
            try:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
            try:
                report_creator_problem(
                    "how_research_script", "How script writing failed.",
                    exc, job_id=job_id
                )
            except Exception as incident_error:
                print("How incident report failed:", type(incident_error).__name__,
                      str(incident_error)[:180], flush=True)
            await context.bot.send_message(
                chat_id=chat.id,
                text=creator_problem_message("How research and script generation")
            )
        finally:
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                pass

    context.application.create_task(research_task(), update=update)
    return True


def _how_idea_keyboard(index, session_id=None):
    prefix = "howidea:" + str(session_id) + ":" if session_id else "howidea:"
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("Choose this idea", callback_data=prefix + "choose:" + str(index)),
        InlineKeyboardButton("Save for later", callback_data=prefix + "hold:" + str(index)),
        InlineKeyboardButton("Not for me", callback_data=prefix + "skip:" + str(index)),
    ]])


async def _send_how_ideas(message, context, session=None):
    from idea_history import latest_idea_session
    user_id = getattr(getattr(message, "from_user", None), "id", None)
    chat_id = getattr(getattr(message, "chat", None), "id", None)
    if session is None and user_id is not None and chat_id is not None:
        session = latest_idea_session(CREATOR_ID, user_id, chat_id, "how", INBOX)
    if session is None:
        raise ValueError("There are no saved How ideas awaiting selection.")
    ideas = session["ideas"]
    session_id = session["session_id"]
    sent = 0
    for index, idea in enumerate(ideas):
        if session["states"][index] != "pending":
            continue
        title = " ".join(str(idea.get("title") or "Untitled").split())[:180]
        angle = " ".join(str(idea.get("angle") or "").split())[:1800]
        lines = [
            "STORY SUGGESTION " + str(index + 1) + " OF " + str(len(ideas)),
            "",
            title,
            "",
            "Command: /how",
            "Creative theme: How",
            "",
            "One possible story direction:",
            angle or "Explore this question through a clear, evidence-led explanation.",
            "",
            "This is simply an idea to explore. Please choose it if it interests you, save it for later, or skip it — whichever feels right."
        ]
        idea_text = "\n".join(lines)
        if len(idea_text) > 3900:
            idea_text = idea_text[:3850] + "\n[Idea shortened to fit Telegram.]"
        await message.reply_text(
            idea_text,
            reply_markup=_how_idea_keyboard(index, session_id),
            disable_web_page_preview=True
        )
        sent += 1
    if not sent:
        await message.reply_text("All these How ideas have already been handled or are starting. Send /how for fresh ideas.")

async def _refresh_how_idea_keyboard(q, context, ideas):
    states = context.user_data.get("how_idea_states", {})
    await q.edit_message_reply_markup(reply_markup=None)
    if len(states) >= len(ideas):
        context.user_data.pop("how_ideas", None)
        context.user_data.pop("how_idea_states", None)


async def how_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """How alone suggests ideas; /how TOPIC starts direct research/script writing."""
    message = update.effective_message
    if not allowed(update):
        await message.reply_text("This bot is not linked to your Telegram account yet. Send /request first.")
        return
    if not production_access_allowed():
        await message.reply_text("How is unavailable while Admin production access is paused or unauthorized.")
        return
    if not special_creator_mode_enabled("how"):
        await message.reply_text("The How special mode is currently disabled for your Creator account. Please ask Admin to enable it.")
        return

    question = " ".join(context.args or []).strip()
    if question:
        if len(question) > 500:
            await message.reply_text("Keep the How topic within 500 characters.")
            return
        await _how_start_job(update, context, question)
        return

    from idea_history import latest_idea_session, save_idea_session, get_idea_session
    existing = latest_idea_session(CREATOR_ID, update.effective_user.id, update.effective_chat.id, "how", INBOX)
    if existing:
        await message.reply_text("Your saved How ideas are ready. I'm resending the ideas still awaiting your choice.")
        try:
            await _send_how_ideas(message, context, existing)
        except Exception as exc:
            print("Saved How idea delivery failed:", type(exc).__name__, str(exc)[:250], flush=True)
            await message.reply_text("Your How ideas are safely saved. Telegram could not deliver them all; send /how again to retry without another AI call.")
        return

    progress = await message.reply_text(
        "I'm generating three fresh How ideas now. I'll send each idea separately with its own Choose, Save, and Skip buttons."
    )
    try:
        from pipeline import how_pipeline
        ideas = await tracked_creator_to_thread(
            "how_idea_discovery", how_pipeline.generate_ideas, CREATOR_ID, INBOX
        )
        if not isinstance(ideas, list) or not ideas:
            raise ValueError("How idea discovery returned no usable ideas.")
        session_id = save_idea_session(
            CREATOR_ID, update.effective_user.id, update.effective_chat.id,
            "how", ideas, INBOX
        )
        session = get_idea_session(
            CREATOR_ID, update.effective_user.id, update.effective_chat.id,
            "how", session_id, INBOX
        )
        await progress.edit_text("I've generated your How ideas. I'm sending them now, one message per idea.")
        await _send_how_ideas(message, context, session)
        await progress.edit_text("Your How ideas are ready above. Choose any idea, save it for later, or skip it.")
    except Exception as exc:
        print("How idea discovery or delivery failed:", type(exc).__name__, str(exc)[:500], flush=True)
        try:
            await progress.edit_text(
                "I couldn't finish delivering your How ideas just now. Any ideas already generated are saved; send /how again to retry without another AI call."
            )
        except Exception:
            await message.reply_text("How idea discovery could not complete. Please try /how again or send /support if it continues.")

async def how_idea_selected(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return

    session_match = re.fullmatch(r"howidea:([0-9a-f]{16}):(choose|hold|skip):(\d+)", q.data or "")
    if session_match:
        from idea_history import get_idea_session, transition_idea_session_item
        session_id, action, raw_index = session_match.groups()
        index = int(raw_index)
        session = get_idea_session(
            CREATOR_ID, q.from_user.id, q.message.chat.id, "how", session_id, INBOX
        )
        if session is None or not 0 <= index < len(session["ideas"]):
            await q.answer("This How idea session could not be found. Send /how for fresh ideas.", show_alert=True)
            return
        idea = session["ideas"][index]
        title = str(idea.get("title") or "").strip()
        angle = str(idea.get("angle") or "").strip()
        if not title:
            await q.answer("This idea is invalid.", show_alert=True)
            return
        if action == "skip":
            changed = transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "how",
                session_id, index, ("pending",), "skipped", INBOX
            )
            await q.answer("Idea skipped." if changed else "This idea has already been handled.")
            if changed:
                await q.edit_message_reply_markup(reply_markup=None)
            return
        if action == "hold":
            try:
                held_path = Path(INBOX) / "held_topics.json"
                records = json.loads(held_path.read_text(encoding="utf-8")) if held_path.is_file() else []
                if not isinstance(records, list):
                    raise ValueError("Held ideas store is invalid.")
                if not any(
                    isinstance(item, dict) and item.get("source_type") == "how_idea"
                    and item.get("creator_id") == CREATOR_ID and item.get("title") == title
                    for item in records
                ):
                    records.append({
                        "title": title, "premise": angle, "source_type": "how_idea",
                        "creator_id": CREATOR_ID, "status": "held",
                        "held_at": datetime.now().isoformat()
                    })
                    held_path.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                changed = transition_idea_session_item(
                    CREATOR_ID, q.from_user.id, q.message.chat.id, "how",
                    session_id, index, ("pending",), "saved", INBOX
                )
                await q.answer("Saved for later." if changed else "This idea has already been handled.")
                if changed:
                    await q.edit_message_reply_markup(reply_markup=None)
                return
            except Exception as exc:
                await q.answer("Could not save this idea: " + type(exc).__name__, show_alert=True)
                return
        if action != "choose":
            await q.answer("Unknown How idea action.", show_alert=True)
            return
        if not production_access_allowed():
            await q.answer("Production is not authorized.", show_alert=True)
            return
        claimed = transition_idea_session_item(
            CREATOR_ID, q.from_user.id, q.message.chat.id, "how",
            session_id, index, ("pending",), "starting", INBOX
        )
        if not claimed:
            await q.answer("This idea is already being started or has been handled.")
            return
        await q.answer("Starting your How idea.")
        try:
            started = await _how_start_job(update, context, title)
        except Exception as exc:
            transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "how",
                session_id, index, ("starting",), "pending", INBOX
            )
            print("How idea start failed:", type(exc).__name__, str(exc)[:300], flush=True)
            await q.message.reply_text("I couldn't start that How idea yet. It is still saved; please tap Choose again.")
            return
        if started:
            transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "how",
                session_id, index, ("starting",), "chosen", INBOX
            )
            await q.edit_message_reply_markup(reply_markup=None)
        else:
            transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "how",
                session_id, index, ("starting",), "pending", INBOX
            )
        return

    # Compatibility for older messages created before durable idea sessions.
    try:
        action, raw_index = q.data.rsplit(":", 2)[1:]
        index = int(raw_index)
    except (ValueError, TypeError):
        await q.answer("Invalid How idea action.", show_alert=True)
        return
    ideas = context.user_data.get("how_ideas", [])
    if not isinstance(ideas, list) or not 0 <= index < len(ideas):
        await q.answer("This older How idea has expired. Send /how for saved ideas.", show_alert=True)
        return
    states = context.user_data.setdefault("how_idea_states", {})
    if index in states:
        await q.answer("This idea has already been handled or is starting.")
        return
    idea = ideas[index]
    title = str(idea.get("title") or "").strip()
    angle = str(idea.get("angle") or "").strip()
    if not title:
        await q.answer("This idea is invalid.", show_alert=True)
        return
    if action == "skip":
        states[index] = "skipped"
        await q.answer("Idea skipped.")
        await _refresh_how_idea_keyboard(q, context, ideas)
        return
    if action == "hold":
        try:
            held_path = Path(INBOX) / "held_topics.json"
            records = json.loads(held_path.read_text(encoding="utf-8")) if held_path.is_file() else []
            if not isinstance(records, list):
                raise ValueError("Held ideas store is invalid.")
            if not any(isinstance(item, dict) and item.get("source_type") == "how_idea"
                       and item.get("creator_id") == CREATOR_ID and item.get("title") == title for item in records):
                records.append({"title": title, "premise": angle, "source_type": "how_idea",
                                "creator_id": CREATOR_ID, "status": "held", "held_at": datetime.now().isoformat()})
                held_path.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            states[index] = "saved"
            await q.answer("Saved for later.")
            await _refresh_how_idea_keyboard(q, context, ideas)
            return
        except Exception as exc:
            await q.answer("Could not save this idea: " + type(exc).__name__, show_alert=True)
            return
    if action != "choose":
        await q.answer("Unknown How idea action.", show_alert=True)
        return
    if not production_access_allowed():
        await q.answer("Production is not authorized.", show_alert=True)
        return
    states[index] = "starting"
    try:
        started = await _how_start_job(update, context, title)
    except Exception as exc:
        states.pop(index, None)
        print("How idea start failed:", type(exc).__name__, str(exc)[:300], flush=True)
        await q.answer("Could not start this idea. It remains available; try again.", show_alert=True)
        return
    if not started:
        states.pop(index, None)
        await q.answer("This idea was not started. It remains available.", show_alert=True)
        return
    states[index] = "chosen"
    await q.answer("How job started.")
    await _refresh_how_idea_keyboard(q, context, ideas)

async def _how_render_task(context, chat_id, job_id, queue_message=None):
    from pipeline import how_pipeline
    multibot_bridge.set_standalone_quota_activity(
        job_id, True, CREATOR_ID, "how_queue_wait"
    )
    heartbeat = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
    queue_monitor = (
        asyncio.create_task(_creator_queue_status_monitor(
            context.bot, chat_id, job_id, "production", queue_message, "how"
        )) if queue_message is not None else None
    )
    lock_handle = None
    try:
        from model_queue import model_queue_lock

        def acquire_lock():
            handle = model_queue_lock("production:video", timeout=21600)
            handle.__enter__()
            return handle

        lock_handle = await asyncio.to_thread(acquire_lock)
        # Recheck Admin policy after waiting in the shared production queue.
        if not production_access_allowed():
            raise PermissionError("Admin paused production or revoked this Creator's authorization.")
        from pipeline.approvals import require_creator_incident_clear
        require_creator_incident_clear({"creator_id": CREATOR_ID, "job_id": job_id})
        with multibot_bridge.connect() as db:
            reservation = db.execute(
                "SELECT status,creator_id FROM standalone_quota_usage WHERE job_id=?",
                (job_id,)
            ).fetchone()
        if not reservation or reservation["status"] != "running" or reservation["creator_id"] != CREATOR_ID:
            raise PermissionError("Active Admin quota reservation is missing.")

        multibot_bridge.set_standalone_quota_activity(
            job_id, True, CREATOR_ID, "how_special_render"
        )
        await tracked_creator_to_thread("how_special_render", how_pipeline.render_job, job_id)

        job = how_pipeline.load_job(job_id)
        video_path = Path(job["outputs"]["telegram_video"])
        if not video_path.is_file() or video_path.is_symlink():
            raise FileNotFoundError("Verified How Telegram MP4 is missing.")
        job["outputs"]["review_delivery_status"] = "sending"
        how_pipeline.save_job(job)
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Approve final video", callback_data="how:video:approve:" + job_id),
            InlineKeyboardButton("Reject video", callback_data="how:video:reject:" + job_id),
        ]])
        try:
            target_chat_id = validate_creator_private_chat(CREATOR_ID, chat_id)
            with video_path.open("rb") as video_file:
                message = await context.bot.send_video(
                    chat_id=target_chat_id, video=InputFile(video_file, filename=_review_video_filename(job_id)),
                    caption=how_pipeline.video_review_text(job_id),
                    reply_markup=keyboard, supports_streaming=True
                )
            record_creator_delivery(
                CREATOR_ID, job_id, "review_video", target_chat_id, message
            )
            job = how_pipeline.load_job(job_id)
            job["outputs"]["review_delivery_status"] = "sent"
            job["outputs"]["review_delivered_at"] = datetime.now(timezone.utc).isoformat()
            how_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_activity(job_id, False, CREATOR_ID)
        except Exception as send_error:
            job = how_pipeline.load_job(job_id)
            job["outputs"]["review_delivery_status"] = "uncertain"
            job["outputs"]["review_delivery_error"] = type(send_error).__name__ + ": " + str(send_error)[:250]
            how_pipeline.save_job(job)
            raise RuntimeError("Final video delivery outcome is uncertain; automatic resend is disabled.") from send_error

    except Exception as exc:
        try:
            job = how_pipeline.load_job(job_id)
            for stage_name in ("audio", "render"):
                if job["stages"][stage_name]["status"] == "running":
                    how_pipeline.stage(job_id, stage_name, "failed", type(exc).__name__ + ": " + str(exc)[:600])
                    break
            delivery_uncertain = job.get("outputs", {}).get("review_delivery_status") == "uncertain"
            if not delivery_uncertain:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
        except Exception as state_error:
            print("How failure-state persistence failed:", type(state_error).__name__, str(state_error)[:180], flush=True)
        try:
            report_creator_problem("how_video_production", "How special-workflow video rendering or delivery failed.", exc, job_id=job_id)
        except Exception as incident_error:
            print("How production incident report failed:", type(incident_error).__name__, str(incident_error)[:180], flush=True)
        await context.bot.send_message(
            chat_id=chat_id, text=creator_problem_message("How video production")
        )
    finally:
        if queue_monitor is not None and not queue_monitor.done():
            queue_monitor.cancel()
            try:
                await queue_monitor
            except asyncio.CancelledError:
                pass
        heartbeat.cancel()
        try:
            await heartbeat
        except asyncio.CancelledError:
            pass
        if lock_handle is not None:
            try:
                await asyncio.to_thread(lock_handle.__exit__, None, None, None)
            except Exception as unlock_error:
                print("How production lock release failed:", type(unlock_error).__name__, flush=True)


async def how_script_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await _safe_callback_ack(q, context, "Not authorised.", show_alert=True)
        return
    await _safe_callback_ack(q, context, "Processing script decision…")
    _, _, decision, job_id = q.data.split(":", 3)
    from pipeline import how_pipeline
    if not how_pipeline.owns_job(job_id, CREATOR_ID):
        await _safe_callback_ack(q, context, "This How job does not belong to this Creator.", show_alert=True)
        return
    if decision == "reject":
        try:
            job = how_pipeline.load_job(job_id)
            if job["stages"]["script"]["status"] != "awaiting_approval":
                raise PermissionError("Script is not awaiting approval.")
            job["overall_status"] = "script_rejected"
            how_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
            await _safe_callback_ack(q, context, "Script rejected.")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("How script rejected. No narration or video was generated.")
        except Exception as exc:
            await _safe_callback_ack(q, context, str(exc)[:180], show_alert=True)
        return
    if decision != "approve":
        await _safe_callback_ack(q, context, "Unknown decision.", show_alert=True)
        return
    if not production_access_allowed():
        await _safe_callback_ack(q, context, "Admin production access is paused or unauthorized.", show_alert=True)
        return
    try:
        from pipeline.approvals import require_creator_incident_clear
        require_creator_incident_clear({"creator_id": CREATOR_ID, "job_id": job_id})
        how_pipeline.approve_script(job_id, CREATOR_ID)
        approved_job = how_pipeline.load_job(job_id)
        from pipeline.special_renderer_registry import ensure_special_renderer_available
        try:
            ensure_special_renderer_available(
                "how", approved_job.get("special_generator_snapshot") or "An"
            )
        except RuntimeError:
            from production_modes import production_mode_label
            mode_label = production_mode_label(
                approved_job.get("special_generator_snapshot") or "An"
            )
            await _safe_callback_ack(q, context, "Script approved; video renderer unavailable.", show_alert=True)
            await q.edit_message_text(
                "Script approved and saved. The selected renderer (" + mode_label
                + ") is not installed and verified yet, so video production was not queued. "
                  "No video production was queued. Install and verify the configured adapter, or change the workflow's code-defined generator."
            )
            return
        await _safe_callback_ack(q, context, "Script approved.")
        await q.edit_message_reply_markup(reply_markup=None)
        queue_message = None
        try:
            from pipeline.workflow_routing import video_provider_label
            renderer_label = video_provider_label(
                "how",
                approved_job.get("special_generator_snapshot") or "An",
                approved_job.get("video_provider_snapshot")
            )
            queue_message = await q.message.reply_text(
                "Script approved. Entering the " + renderer_label + " queue.\nJob: " + job_id
            )
        except Exception as notify_error:
            print("How production queue notice unavailable:", type(notify_error).__name__, str(notify_error)[:180], flush=True)
        context.application.create_task(
            _how_render_task(context, q.message.chat_id, job_id, queue_message), update=update
        )
    except Exception as exc:
        await q.message.reply_text("How script approval could not start production: " + str(exc)[:350])


async def how_video_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    _, _, decision, job_id = q.data.split(":", 3)
    from pipeline import how_pipeline
    if not how_pipeline.owns_job(job_id, CREATOR_ID):
        await q.answer("This How job does not belong to this Creator.", show_alert=True)
        return
    try:
        job = how_pipeline.load_job(job_id)
        if job["stages"]["video_review"]["status"] != "awaiting_approval":
            raise PermissionError("This video is not awaiting final review.")
        if job["outputs"].get("review_delivery_status") != "sent":
            raise PermissionError("Final video delivery is not confirmed.")
        if decision == "reject":
            job["overall_status"] = "video_rejected"
            how_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
            await q.answer("Video rejected.")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("How video rejected. No upload or public release was started.")
            return
        if decision != "approve" or not production_access_allowed():
            raise PermissionError("Admin policy is paused or the decision is invalid.")
        job["approvals"]["finished_video"] = True
        job["stages"]["video_review"] = {
            "status": "complete", "updated_at": datetime.now(timezone.utc).isoformat(),
            "detail": "Creator approved the final How explainer video."
        }
        job["overall_status"] = "finished_video_approved"
        how_pipeline.save_job(job)
        multibot_bridge.set_standalone_quota_status(job_id, "completed", CREATOR_ID)
        await q.answer("Final video approved.")
        await q.edit_message_reply_markup(reply_markup=None)
        await q.message.reply_text(
            "Final How explainer approved. Your MP4 and reference list are above. "
            "No YouTube upload or public release was started; those actions remain separate."
        )
    except Exception as exc:
        await q.answer(str(exc)[:180], show_alert=True)



def _why_idea_keyboard(index, session_id=None):
    prefix = "whyidea:" + str(session_id) + ":" if session_id else "whyidea:"
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("Choose this idea", callback_data=prefix + "choose:" + str(index)),
        InlineKeyboardButton("Save for later", callback_data=prefix + "hold:" + str(index)),
        InlineKeyboardButton("Not for me", callback_data=prefix + "skip:" + str(index)),
    ]])


async def _send_why_ideas(message, context, session=None):
    from idea_history import latest_idea_session
    user_id = getattr(getattr(message, "from_user", None), "id", None)
    chat_id = getattr(getattr(message, "chat", None), "id", None)
    if session is None and user_id is not None and chat_id is not None:
        session = await asyncio.to_thread(latest_idea_session, CREATOR_ID, user_id, chat_id, "why", INBOX)
    if session is None:
        raise ValueError("There are no saved Why ideas awaiting selection.")
    ideas = session["ideas"]
    session_id = session["session_id"]
    sent = 0
    for index, idea in enumerate(ideas):
        if session["states"][index] != "pending":
            continue
        title = " ".join(str(idea.get("title") or "Untitled").split())[:180]
        angle = " ".join(str(idea.get("angle") or "").split())[:1800]
        lines = [
            "STORY SUGGESTION " + str(index + 1) + " OF " + str(len(ideas)),
            "",
            title,
            "",
            "Command: /why",
            "Creative theme: Why",
            "",
            "One possible story direction:",
            angle or "Explore this question through a clear, evidence-led explanation.",
            "",
            "This is simply an idea to explore. Please choose it if it interests you, save it for later, or skip it — whichever feels right."
        ]
        idea_text = "\n".join(lines)
        if len(idea_text) > 3900:
            idea_text = idea_text[:3850] + "\n[Idea shortened to fit Telegram.]"
        await message.reply_text(
            idea_text,
            reply_markup=_why_idea_keyboard(index, session_id),
            disable_web_page_preview=True
        )
        sent += 1
    if not sent:
        await message.reply_text("All these Why ideas have already been handled or are starting. Send /why for fresh ideas.")

async def _refresh_why_idea_keyboard(q, context, ideas):
    states = context.user_data.get("why_idea_states", {})
    await q.edit_message_reply_markup(reply_markup=None)
    if len(states) >= len(ideas):
        context.user_data.pop("why_ideas", None)
        context.user_data.pop("why_idea_states", None)


async def why_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Why alone suggests ideas; /why TOPIC starts direct research/script writing."""
    message = update.effective_message
    if not allowed(update):
        await message.reply_text("This bot is not linked to your Telegram account yet. Send /request first.")
        return
    if not production_access_allowed():
        await message.reply_text("Why is unavailable while Admin production access is paused or unauthorized.")
        return
    if not special_creator_mode_enabled("why"):
        await message.reply_text("The Why special mode is currently disabled for your Creator account. Please ask Admin to enable it.")
        return

    question = " ".join(context.args or []).strip()
    if question:
        if len(question) > 500:
            await message.reply_text("Keep the Why topic within 500 characters.")
            return
        await _why_start_job(update, context, question)
        return

    from idea_history import latest_idea_session, save_idea_session, get_idea_session
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    try:
        existing = await asyncio.to_thread(latest_idea_session, CREATOR_ID, user_id, chat_id, "why", INBOX)
    except Exception as exc:
        print("Why saved-session lookup failed:", type(exc).__name__, str(exc)[:400], flush=True)
        await message.reply_text(
            "I couldn't check your saved Why ideas, so I did not make another AI call. "
            "Please contact Admin with diagnostic: WHY-SESSION-LOOKUP."
        )
        return
    if existing:
        await message.reply_text("Your saved Why ideas are ready. I'm resending the ideas still awaiting your choice.")
        try:
            await _send_why_ideas(message, context, existing)
        except Exception as exc:
            print("Saved Why idea delivery failed:", type(exc).__name__, str(exc)[:400], flush=True)
            await message.reply_text(
                "Your Why ideas are saved. Telegram could not deliver them all; send /why again "
                "to retry without another AI call."
            )
        return

    progress = await message.reply_text(
        "I'm generating three fresh Why ideas now. I'll send each idea separately with its own Choose, Save, and Skip buttons."
    )
    phase = "generation"
    session_saved = False
    try:
        from pipeline import why_pipeline
        ideas = await tracked_creator_to_thread(
            "why_idea_discovery", why_pipeline.generate_ideas, CREATOR_ID, INBOX
        )
        if not isinstance(ideas, list) or not ideas:
            raise ValueError("Why idea discovery returned no usable ideas.")

        phase = "persistence"
        session_id = await asyncio.to_thread(
            save_idea_session, CREATOR_ID, user_id, chat_id, "why", ideas, INBOX
        )
        session = await asyncio.to_thread(
            get_idea_session, CREATOR_ID, user_id, chat_id, "why", session_id, INBOX
        )
        # A commit is not considered successful until the exact session can be
        # read back. Recover a commit-then-error using the newest matching row.
        if session is None:
            recovered = await asyncio.to_thread(
                latest_idea_session, CREATOR_ID, user_id, chat_id, "why", INBOX
            )
            expected = [
                {"title": str(item.get("title") or "").strip()[:300],
                 "angle": str(item.get("angle") or item.get("premise") or "").strip()[:5000]}
                for item in ideas if isinstance(item, dict) and str(item.get("title") or "").strip()
            ]
            if recovered and recovered.get("ideas") == expected:
                session = recovered
        if session is None or session.get("session_id") != session_id:
            raise RuntimeError("Why idea session commit could not be verified by read-back.")
        session_saved = True

        phase = "delivery"
        await progress.edit_text("I've generated and safely saved your Why ideas. I'm sending them now, one message per idea.")
        await _send_why_ideas(message, context, session)
        await progress.edit_text("Your Why ideas are ready above. Choose any idea, save it for later, or skip it.")
    except Exception as exc:
        print(
            "Why idea workflow failed:",
            "phase=" + phase,
            type(exc).__name__, str(exc)[:500],
            flush=True
        )
        try:
            if session_saved:
                notice = (
                    "Your Why ideas are safely saved. Telegram delivery was interrupted; "
                    "send /why again to retry without another AI call."
                )
            elif phase == "persistence":
                notice = (
                    "Why ideas were generated, but saving could not be confirmed. "
                    "No delivery was attempted. Please contact Admin with diagnostic: WHY-SESSION-SAVE."
                )
            else:
                notice = (
                    "Why idea generation did not complete. No saved session was created. "
                    "Please try /why again; this may require a new AI call."
                )
            await progress.edit_text(notice)
        except Exception:
            if session_saved:
                await message.reply_text("Your Why ideas are safely saved. Send /why to retry delivery without another AI call.")
            else:
                await message.reply_text("Why idea processing failed at " + phase + ". Please contact Admin with diagnostic: WHY-" + phase.upper() + ".")


async def why_idea_selected(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return

    session_match = re.fullmatch(r"whyidea:([0-9a-f]{16}):(choose|hold|skip):(\d+)", q.data or "")
    if session_match:
        from idea_history import get_idea_session, transition_idea_session_item
        session_id, action, raw_index = session_match.groups()
        index = int(raw_index)
        session = await asyncio.to_thread(
            get_idea_session, CREATOR_ID, q.from_user.id, q.message.chat.id, "why", session_id, INBOX
        )
        if session is None or not 0 <= index < len(session["ideas"]):
            await q.answer("This Why idea session could not be found. Send /why for fresh ideas.", show_alert=True)
            return
        idea = session["ideas"][index]
        title = str(idea.get("title") or "").strip()
        angle = str(idea.get("angle") or "").strip()
        if not title:
            await q.answer("This idea is invalid.", show_alert=True)
            return
        if action == "skip":
            changed = await asyncio.to_thread(
                transition_idea_session_item, CREATOR_ID, q.from_user.id,
                q.message.chat.id, "why", session_id, index, ("pending",), "skipped", INBOX
            )
            await q.answer("Idea skipped." if changed else "This idea has already been handled.")
            if changed:
                await q.edit_message_reply_markup(reply_markup=None)
            return
        if action == "hold":
            try:
                held_path = Path(INBOX) / "held_topics.json"
                lock_path = held_path.with_suffix(held_path.suffix + ".lock")
                if held_path.is_symlink() or lock_path.is_symlink():
                    raise PermissionError("Unsafe held-ideas storage path.")
                with lock_path.open("a+") as held_lock:
                    fcntl.flock(held_lock.fileno(), fcntl.LOCK_EX)
                    temp_path = None
                    try:
                        records = json.loads(held_path.read_text(encoding="utf-8")) if held_path.is_file() else []
                        if not isinstance(records, list):
                            raise ValueError("Held ideas store is invalid.")
                        if not any(
                            isinstance(item, dict) and item.get("source_type") == "why_idea"
                            and item.get("creator_id") == CREATOR_ID and item.get("title") == title
                            for item in records
                        ):
                            records.append({
                                "title": title, "premise": angle, "source_type": "why_idea",
                                "creator_id": CREATOR_ID, "status": "held",
                                "held_at": datetime.now().isoformat()
                            })
                            temp_path = held_path.with_name(held_path.name + "." + uuid.uuid4().hex + ".tmp")
                            with temp_path.open("x", encoding="utf-8") as output:
                                output.write(json.dumps(records, ensure_ascii=False, indent=2) + "\n")
                                output.flush()
                                os.fsync(output.fileno())
                            os.replace(temp_path, held_path)
                    finally:
                        if temp_path is not None:
                            temp_path.unlink(missing_ok=True)
                        fcntl.flock(held_lock.fileno(), fcntl.LOCK_UN)
                changed = await asyncio.to_thread(
                    transition_idea_session_item, CREATOR_ID, q.from_user.id,
                    q.message.chat.id, "why", session_id, index, ("pending",), "saved", INBOX
                )
                await q.answer("Saved for later." if changed else "This idea has already been handled.")
                if changed:
                    await q.edit_message_reply_markup(reply_markup=None)
                return
            except Exception as exc:
                await q.answer("Could not save this idea: " + type(exc).__name__, show_alert=True)
                return
        if action != "choose":
            await q.answer("Unknown Why idea action.", show_alert=True)
            return
        if not production_access_allowed():
            await q.answer("Production is not authorized.", show_alert=True)
            return
        claimed = await asyncio.to_thread(
            transition_idea_session_item, CREATOR_ID, q.from_user.id,
            q.message.chat.id, "why", session_id, index, ("pending",), "starting", INBOX
        )
        if not claimed:
            await q.answer("This idea is already being started or has been handled.")
            return
        await q.answer("Starting your Why idea.")
        try:
            started = await _why_start_job(update, context, title)
        except Exception as exc:
            await asyncio.to_thread(
                transition_idea_session_item, CREATOR_ID, q.from_user.id,
                q.message.chat.id, "why", session_id, index, ("starting",), "pending", INBOX
            )
            print("Why idea start failed:", type(exc).__name__, str(exc)[:300], flush=True)
            await q.message.reply_text("I couldn't start that Why idea yet. It is still saved; please tap Choose again.")
            return
        if started:
            await asyncio.to_thread(
                transition_idea_session_item, CREATOR_ID, q.from_user.id,
                q.message.chat.id, "why", session_id, index, ("starting",), "chosen", INBOX
            )
            await q.edit_message_reply_markup(reply_markup=None)
        else:
            await asyncio.to_thread(
                transition_idea_session_item, CREATOR_ID, q.from_user.id,
                q.message.chat.id, "why", session_id, index, ("starting",), "pending", INBOX
            )
        return

    # Compatibility for older messages created before durable idea sessions.
    try:
        action, raw_index = q.data.rsplit(":", 2)[1:]
        index = int(raw_index)
    except (ValueError, TypeError):
        await q.answer("Invalid Why idea action.", show_alert=True)
        return
    ideas = context.user_data.get("why_ideas", [])
    if not isinstance(ideas, list) or not 0 <= index < len(ideas):
        await q.answer("This older Why idea has expired. Send /why for saved ideas.", show_alert=True)
        return
    states = context.user_data.setdefault("why_idea_states", {})
    if index in states:
        await q.answer("This idea has already been handled or is starting.")
        return
    idea = ideas[index]
    title = str(idea.get("title") or "").strip()
    angle = str(idea.get("angle") or "").strip()
    if not title:
        await q.answer("This idea is invalid.", show_alert=True)
        return
    if action == "skip":
        states[index] = "skipped"
        await q.answer("Idea skipped.")
        await _refresh_why_idea_keyboard(q, context, ideas)
        return
    if action == "hold":
        try:
            held_path = Path(INBOX) / "held_topics.json"
            records = json.loads(held_path.read_text(encoding="utf-8")) if held_path.is_file() else []
            if not isinstance(records, list):
                raise ValueError("Held ideas store is invalid.")
            if not any(isinstance(item, dict) and item.get("source_type") == "why_idea"
                       and item.get("creator_id") == CREATOR_ID and item.get("title") == title for item in records):
                records.append({"title": title, "premise": angle, "source_type": "why_idea",
                                "creator_id": CREATOR_ID, "status": "held", "held_at": datetime.now().isoformat()})
                held_path.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            states[index] = "saved"
            await q.answer("Saved for later.")
            await _refresh_why_idea_keyboard(q, context, ideas)
            return
        except Exception as exc:
            await q.answer("Could not save this idea: " + type(exc).__name__, show_alert=True)
            return
    if action != "choose":
        await q.answer("Unknown Why idea action.", show_alert=True)
        return
    if not production_access_allowed():
        await q.answer("Production is not authorized.", show_alert=True)
        return
    states[index] = "starting"
    try:
        started = await _why_start_job(update, context, title)
    except Exception as exc:
        states.pop(index, None)
        print("Why idea start failed:", type(exc).__name__, str(exc)[:300], flush=True)
        await q.answer("Could not start this idea. It remains available; try again.", show_alert=True)
        return
    if not started:
        states.pop(index, None)
        await q.answer("This idea was not started. It remains available.", show_alert=True)
        return
    states[index] = "chosen"
    await q.answer("Why job started.")
    await _refresh_why_idea_keyboard(q, context, ideas)

async def _why_start_job(update, context, question):
    """Reserve the shared Admin quota, then run the independent Why research path."""
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if message is None or chat is None or user is None:
        return False
    if not allowed(update) or not production_access_allowed():
        await message.reply_text("I'm sorry, but Why stories are temporarily unavailable. Please check /status or send /support and I'll help you.")
        return False

    special_config = special_creator_mode_config("why")
    if not special_config["enabled"]:
        await message.reply_text("The Why special mode is disabled for this Creator account.")
        return False
    from pipeline.workflow_routing import special_workflow_generator
    # Script/research generation is renderer-independent. The frozen Why mode
    # is recorded on the job now; renderer availability is checked only after
    # the Creator approves the script, immediately before video production.
    generator_mode = special_workflow_generator("why")
    from pipeline import why_pipeline
    job_id = why_pipeline.new_job_id()
    reserved = False
    try:
        multibot_bridge.reserve_standalone_quota(CREATOR_ID, job_id)
        reserved = True
        why_pipeline.create_job(job_id, CREATOR_ID, question, chat.id, generator_mode=generator_mode)
        try:
            from idea_history import record_ideas
            record_ideas(
                CREATOR_ID, [{"title": question, "premise": question}],
                "why_direct", INBOX, status="submitted"
            )
        except Exception as history_error:
            print("Why direct-topic history update failed:", type(history_error).__name__, str(history_error)[:180], flush=True)
        multibot_bridge.set_standalone_quota_activity(
            job_id, True, CREATOR_ID, "why_research_script"
        )
    except Exception as exc:
        if reserved:
            try:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
        await message.reply_text("Why job could not be reserved: " + str(exc)[:350])
        return False

    try:
        await message.reply_text(
            "Thanks for your Why question! I'm looking into reliable sources and shaping them into an engaging Why explainer script.\n\n"
            "I'll send you the complete script to review. Video production will begin only after you approve it."
        )
    except Exception as notify_error:
        # Telegram notification failure must not prevent the already-reserved job
        # from entering its research/script task.
        print("Why reservation notice delivery failed:", type(notify_error).__name__,
              str(notify_error)[:180], flush=True)

    async def research_task():
        heartbeat = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
        queue_message = None
        try:
            queue_message = await context.bot.send_message(
                chat_id=chat.id, text="Why script queue registered. Checking the live writer position.\nJob: " + job_id
            )
        except Exception as notify_error:
            print("Why queue notice unavailable; continuing:", type(notify_error).__name__, str(notify_error)[:180], flush=True)
        if queue_message is not None:
            asyncio.create_task(
                _creator_queue_status_monitor(context.bot, chat.id, job_id, "script", queue_message, "why")
            )
        try:
            generation_error = None
            for attempt in range(2):
                try:
                    if attempt == 0:
                        await tracked_creator_to_thread(
                            "why_research_script", why_pipeline.prepare_job, job_id, question
                        )
                    else:
                        # Reopen failed stages through the owner-scoped retry API;
                        # it reuses validated research and refuses approved scripts.
                        await tracked_creator_to_thread(
                            "why_research_script", why_pipeline.retry_job, job_id, CREATOR_ID
                        )
                    generation_error = None
                    break
                except Exception as exc:
                    generation_error = exc
                    if attempt == 0:
                        print("Why script generation failed; retrying the same job with saved research:",
                              type(exc).__name__, str(exc)[:220], flush=True)
            if generation_error is not None:
                raise generation_error
            multibot_bridge.set_standalone_quota_activity(job_id, False, CREATOR_ID)
            try:
                await _deliver_creator_script_review(context.bot, "why", job_id)
            except Exception as delivery_error:
                print("why script is ready; Telegram review delivery remains pending:",
                      type(delivery_error).__name__, str(delivery_error)[:180], flush=True)
        except Exception as exc:
            try:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
            try:
                report_creator_problem(
                    "why_research_script", "Why script writing failed.",
                    exc, job_id=job_id
                )
            except Exception as incident_error:
                print("Why incident report failed:", type(incident_error).__name__,
                      str(incident_error)[:180], flush=True)
            await context.bot.send_message(
                chat_id=chat.id,
                text=creator_problem_message("Why research and script generation")
            )
        finally:
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                pass

    context.application.create_task(research_task(), update=update)
    return True


async def _why_render_task(context, chat_id, job_id, queue_message=None):
    from pipeline import why_pipeline
    multibot_bridge.set_standalone_quota_activity(
        job_id, True, CREATOR_ID, "why_queue_wait"
    )
    heartbeat = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
    queue_monitor = (
        asyncio.create_task(_creator_queue_status_monitor(
            context.bot, chat_id, job_id, "production", queue_message, "why"
        )) if queue_message is not None else None
    )
    lock_handle = None
    try:
        from model_queue import model_queue_lock

        def acquire_lock():
            handle = model_queue_lock("production:video", timeout=21600)
            handle.__enter__()
            return handle

        lock_handle = await asyncio.to_thread(acquire_lock)
        # Recheck Admin policy after waiting in the shared production queue.
        if not production_access_allowed():
            raise PermissionError("Admin paused production or revoked this Creator's authorization.")
        from pipeline.approvals import require_creator_incident_clear
        require_creator_incident_clear({"creator_id": CREATOR_ID, "job_id": job_id})
        with multibot_bridge.connect() as db:
            reservation = db.execute(
                "SELECT status,creator_id FROM standalone_quota_usage WHERE job_id=?",
                (job_id,)
            ).fetchone()
        if not reservation or reservation["status"] != "running" or reservation["creator_id"] != CREATOR_ID:
            raise PermissionError("Active Admin quota reservation is missing.")

        multibot_bridge.set_standalone_quota_activity(
            job_id, True, CREATOR_ID, "why_special_render"
        )
        await tracked_creator_to_thread("why_special_render", why_pipeline.render_job, job_id)

        job = why_pipeline.load_job(job_id)
        video_path = Path(job["outputs"]["telegram_video"])
        if not video_path.is_file() or video_path.is_symlink():
            raise FileNotFoundError("Verified Why Telegram MP4 is missing.")
        job["outputs"]["review_delivery_status"] = "sending"
        why_pipeline.save_job(job)
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Approve final video", callback_data="why:video:approve:" + job_id),
            InlineKeyboardButton("Reject video", callback_data="why:video:reject:" + job_id),
        ]])
        try:
            target_chat_id = validate_creator_private_chat(CREATOR_ID, chat_id)
            with video_path.open("rb") as video_file:
                message = await context.bot.send_video(
                    chat_id=target_chat_id, video=InputFile(video_file, filename=_review_video_filename(job_id)),
                    caption=why_pipeline.video_review_text(job_id),
                    reply_markup=keyboard, supports_streaming=True
                )
            record_creator_delivery(
                CREATOR_ID, job_id, "review_video", target_chat_id, message
            )
            job = why_pipeline.load_job(job_id)
            job["outputs"]["review_delivery_status"] = "sent"
            job["outputs"]["review_delivered_at"] = datetime.now(timezone.utc).isoformat()
            why_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_activity(job_id, False, CREATOR_ID)
        except Exception as send_error:
            job = why_pipeline.load_job(job_id)
            job["outputs"]["review_delivery_status"] = "uncertain"
            job["outputs"]["review_delivery_error"] = type(send_error).__name__ + ": " + str(send_error)[:250]
            why_pipeline.save_job(job)
            raise RuntimeError("Final video delivery outcome is uncertain; automatic resend is disabled.") from send_error

    except Exception as exc:
        try:
            job = why_pipeline.load_job(job_id)
            for stage_name in ("audio", "render"):
                if job["stages"][stage_name]["status"] == "running":
                    why_pipeline.stage(job_id, stage_name, "failed", type(exc).__name__ + ": " + str(exc)[:600])
                    break
            delivery_uncertain = job.get("outputs", {}).get("review_delivery_status") == "uncertain"
            if not delivery_uncertain:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
        except Exception as state_error:
            print("Why failure-state persistence failed:", type(state_error).__name__, str(state_error)[:180], flush=True)
        try:
            report_creator_problem("why_video_production", "Why special-workflow video rendering or delivery failed.", exc, job_id=job_id)
        except Exception as incident_error:
            print("Why production incident report failed:", type(incident_error).__name__, str(incident_error)[:180], flush=True)
        await context.bot.send_message(
            chat_id=chat_id, text=creator_problem_message("Why video production")
        )
    finally:
        if queue_monitor is not None and not queue_monitor.done():
            queue_monitor.cancel()
            try:
                await queue_monitor
            except asyncio.CancelledError:
                pass
        heartbeat.cancel()
        try:
            await heartbeat
        except asyncio.CancelledError:
            pass
        if lock_handle is not None:
            try:
                await asyncio.to_thread(lock_handle.__exit__, None, None, None)
            except Exception as unlock_error:
                print("Why production lock release failed:", type(unlock_error).__name__, flush=True)


async def why_script_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await _safe_callback_ack(q, context, "Not authorised.", show_alert=True)
        return
    await _safe_callback_ack(q, context, "Processing script decision…")
    _, _, decision, job_id = q.data.split(":", 3)
    from pipeline import why_pipeline
    if not why_pipeline.owns_job(job_id, CREATOR_ID):
        await _safe_callback_ack(q, context, "This Why job does not belong to this Creator.", show_alert=True)
        return
    if decision == "reject":
        try:
            job = why_pipeline.load_job(job_id)
            if job["stages"]["script"]["status"] != "awaiting_approval":
                raise PermissionError("Script is not awaiting approval.")
            job["overall_status"] = "script_rejected"
            why_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
            await _safe_callback_ack(q, context, "Script rejected.")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("Why script rejected. No narration or video was generated.")
        except Exception as exc:
            await _safe_callback_ack(q, context, str(exc)[:180], show_alert=True)
        return
    if decision != "approve":
        await _safe_callback_ack(q, context, "Unknown decision.", show_alert=True)
        return
    if not production_access_allowed():
        await _safe_callback_ack(q, context, "Admin production access is paused or unauthorized.", show_alert=True)
        return
    try:
        from pipeline.approvals import require_creator_incident_clear
        require_creator_incident_clear({"creator_id": CREATOR_ID, "job_id": job_id})
        why_pipeline.approve_script(job_id, CREATOR_ID)
        approved_job = why_pipeline.load_job(job_id)
        from pipeline.special_renderer_registry import ensure_special_renderer_available
        try:
            ensure_special_renderer_available(
                "why", approved_job.get("special_generator_snapshot") or "An"
            )
        except RuntimeError:
            from production_modes import production_mode_label
            mode_label = production_mode_label(
                approved_job.get("special_generator_snapshot") or "An"
            )
            await _safe_callback_ack(q, context, "Script approved; video renderer unavailable.", show_alert=True)
            await q.edit_message_text(
                "Script approved and saved. The selected renderer (" + mode_label
                + ") is not installed and verified yet, so video production was not queued. "
                  "No video production was queued. Install and verify the configured adapter, or change the workflow's code-defined generator."
            )
            return
        await _safe_callback_ack(q, context, "Script approved.")
        await q.edit_message_reply_markup(reply_markup=None)
        queue_message = None
        try:
            from pipeline.workflow_routing import video_provider_label
            renderer_label = video_provider_label(
                "why",
                approved_job.get("special_generator_snapshot") or "An",
                approved_job.get("video_provider_snapshot")
            )
            queue_message = await q.message.reply_text(
                "Script approved. Entering the " + renderer_label + " queue.\nJob: " + job_id
            )
        except Exception as notify_error:
            print("Why production queue notice unavailable:", type(notify_error).__name__, str(notify_error)[:180], flush=True)
        context.application.create_task(
            _why_render_task(context, q.message.chat_id, job_id, queue_message), update=update
        )
    except Exception as exc:
        await q.message.reply_text("Why script approval could not start production: " + str(exc)[:350])


async def why_video_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    _, _, decision, job_id = q.data.split(":", 3)
    from pipeline import why_pipeline
    if not why_pipeline.owns_job(job_id, CREATOR_ID):
        await q.answer("This Why job does not belong to this Creator.", show_alert=True)
        return
    try:
        job = why_pipeline.load_job(job_id)
        if job["stages"]["video_review"]["status"] != "awaiting_approval":
            raise PermissionError("This video is not awaiting final review.")
        if job["outputs"].get("review_delivery_status") != "sent":
            raise PermissionError("Final video delivery is not confirmed.")
        if decision == "reject":
            job["overall_status"] = "video_rejected"
            why_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
            await q.answer("Video rejected.")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("Why video rejected. No upload or public release was started.")
            return
        if decision != "approve" or not production_access_allowed():
            raise PermissionError("Admin policy is paused or the decision is invalid.")
        job["approvals"]["finished_video"] = True
        job["stages"]["video_review"] = {
            "status": "complete", "updated_at": datetime.now(timezone.utc).isoformat(),
            "detail": "Creator approved the final Why explainer video."
        }
        job["overall_status"] = "finished_video_approved"
        why_pipeline.save_job(job)
        multibot_bridge.set_standalone_quota_status(job_id, "completed", CREATOR_ID)
        await q.answer("Final video approved.")
        await q.edit_message_reply_markup(reply_markup=None)
        await q.message.reply_text(
            "Final Why explainer approved. Your MP4 and reference list are above. "
            "No YouTube upload or public release was started; those actions remain separate."
        )
    except Exception as exc:
        await q.answer(str(exc)[:180], show_alert=True)



async def _deliver_whatif_script_review(bot, job_id):
    """Deliver an already-generated script; never invoke research or reserve quota here."""
    from pipeline import whatif_pipeline
    job = whatif_pipeline.load_job(job_id)
    if job.get("creator_id") != CREATOR_ID:
        raise PermissionError("What If script belongs to another Creator.")
    if job.get("stages", {}).get("script", {}).get("status") != "awaiting_approval":
        raise PermissionError("What If script is not awaiting creator approval.")
    with multibot_bridge.connect() as db:
        reservation = db.execute(
            "SELECT status FROM standalone_quota_usage WHERE job_id=? AND creator_id=?",
            (job_id, CREATOR_ID)
        ).fetchone()
    if not reservation or reservation["status"] != "running":
        raise PermissionError("Active Admin quota reservation is required for script delivery.")
    review = whatif_pipeline.script_review_text(job_id)
    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton("Approve script", callback_data="whatif:script:approve:" + job_id),
        InlineKeyboardButton("Reject", callback_data="whatif:script:reject:" + job_id),
    ]])
    target_chat_id = validate_creator_private_chat(CREATOR_ID, job["telegram_chat_id"])
    message = await bot.send_message(
        chat_id=target_chat_id, text=review, reply_markup=keyboard,
        disable_web_page_preview=True
    )
    from pipeline.creator_media_store import record_creator_message
    record_creator_message(CREATOR_ID, job_id, "script_review", target_chat_id, message)
    job = whatif_pipeline.load_job(job_id)
    job.setdefault("outputs", {})["script_review_delivery_status"] = "sent"
    job["outputs"]["script_review_delivery_error"] = ""
    job["outputs"]["script_review_delivered_at"] = datetime.now(timezone.utc).isoformat()
    whatif_pipeline.save_job(job)
    return True



async def whatif_pending_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Resend saved What If scripts after Telegram delivery failure, without regenerating them."""
    message = update.effective_message
    if not allowed(update):
        await message.reply_text("Not authorised.")
        return
    from pipeline import whatif_pipeline
    pending = []
    if whatif_pipeline.JOBS.is_dir():
        for manifest in sorted(whatif_pipeline.JOBS.glob("*/job.json"), reverse=True):
            try:
                job_id = manifest.parent.name
                job = whatif_pipeline.load_job(job_id)
                if (job.get("creator_id") == CREATOR_ID
                        and job.get("stages", {}).get("script", {}).get("status") == "awaiting_approval"
                        and job.get("outputs", {}).get("script_review_delivery_status") not in ("sent", "sending")):
                    pending.append(job_id)
            except Exception as exc:
                print("Skipping unreadable What If review job:", manifest.parent.name,
                      type(exc).__name__, flush=True)
    if not pending:
        await message.reply_text("No saved What If scripts are waiting for review delivery.")
        return
    delivered = 0
    failures = []
    for job_id in pending[:10]:
        try:
            await _deliver_whatif_script_review(context.bot, job_id)
            delivered += 1
        except Exception as exc:
            job = whatif_pipeline.load_job(job_id)
            job.setdefault("outputs", {})["script_review_delivery_status"] = "pending"
            job["outputs"]["script_review_delivery_error"] = (
                type(exc).__name__ + ": " + str(exc)[:300]
            )
            whatif_pipeline.save_job(job)
            failures.append(job_id + " (" + type(exc).__name__ + ")")
    await message.reply_text(
        "Saved What If script reviews delivered: " + str(delivered)
        + ". Still pending: " + str(len(failures))
        + ". Research and script generation were not repeated."
    )


async def _whatif_start_job(update, context, question):
    """Reserve the shared Admin quota, then run the independent What If research path."""
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if message is None or chat is None or user is None:
        return False
    if not allowed(update) or not production_access_allowed():
        await message.reply_text("I'm sorry, but What If stories are temporarily unavailable. Please check /status or send /support and I'll help you.")
        return False

    special_config = special_creator_mode_config("whatif")
    if not special_config["enabled"]:
        await message.reply_text("The What If special mode is disabled for this Creator account.")
        return False
    from pipeline.workflow_routing import special_workflow_generator
    from pipeline.special_renderer_registry import ensure_special_renderer_available
    generator_mode = special_workflow_generator("whatif")
    try:
        ensure_special_renderer_available("whatif", generator_mode)
    except RuntimeError:
        await message.reply_text(
            "What If is configured to use " + str(generator_mode)
            + ", but that special-workflow renderer adapter is not installed and verified. "
              "No job or quota was created. Change this workflow's code-defined generator "
              "in pipeline.workflow_routing.SPECIAL_WORKFLOW_GENERATORS after its adapter is ready."
        )
        return False
    from pipeline import whatif_pipeline
    job_id = whatif_pipeline.new_job_id()
    reserved = False
    try:
        multibot_bridge.reserve_standalone_quota(CREATOR_ID, job_id)
        reserved = True
        whatif_pipeline.create_job(job_id, CREATOR_ID, question, chat.id, generator_mode=generator_mode)
        try:
            from idea_history import record_ideas
            record_ideas(
                CREATOR_ID, [{"title": question, "premise": question}],
                "whatif_direct", INBOX, status="submitted"
            )
        except Exception as history_error:
            print("What If direct-topic history update failed:", type(history_error).__name__, str(history_error)[:180], flush=True)
        multibot_bridge.set_standalone_quota_activity(
            job_id, True, CREATOR_ID, "whatif_research_script"
        )
    except Exception as exc:
        if reserved:
            try:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
        await message.reply_text("What If job could not be reserved: " + str(exc)[:350])
        return False

    try:
        await message.reply_text(
            "Thanks for your What If idea! I'm exploring the evidence, tracing the possible consequences and preparing your creative What If script.\n\n"
            "I'll send you the complete script to review. Video production will begin only after you approve it."
        )
    except Exception as notify_error:
        print("What If reservation notice delivery failed; continuing script generation:",
              type(notify_error).__name__, str(notify_error)[:180], flush=True)

    async def research_task():
        heartbeat = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
        queue_message = None
        try:
            queue_message = await context.bot.send_message(
                chat_id=chat.id, text="What If script queue registered. Checking the live writer position.\nJob: " + job_id
            )
        except Exception as notify_error:
            print("What If queue notice unavailable; continuing:", type(notify_error).__name__, str(notify_error)[:180], flush=True)
        if queue_message is not None:
            asyncio.create_task(
                _creator_queue_status_monitor(context.bot, chat.id, job_id, "script", queue_message, "whatif")
            )
        generation_error = None
        try:
            for attempt in range(2):
                try:
                    if attempt == 0:
                        await tracked_creator_to_thread(
                            "whatif_research_script", whatif_pipeline.prepare_job, job_id, question
                        )
                    else:
                        # Reopen failed stages through the owner-scoped retry API;
                        # it reuses validated research and refuses approved scripts.
                        await tracked_creator_to_thread(
                            "whatif_research_script", whatif_pipeline.retry_job, job_id, CREATOR_ID
                        )
                    generation_error = None
                    break
                except Exception as exc:
                    generation_error = exc
                    if attempt == 0:
                        print("What If script generation failed; retrying the same job with saved research:",
                              type(exc).__name__, str(exc)[:220], flush=True)
        finally:
            heartbeat.cancel()
            try:
                await heartbeat
            except asyncio.CancelledError:
                pass

        if generation_error is not None:
            try:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
            except Exception:
                pass
            try:
                report_creator_problem(
                    "whatif_research_script", "What If script writing failed.",
                    generation_error, job_id=job_id
                )
            except Exception as incident_error:
                print("What If incident report failed:", type(incident_error).__name__,
                      str(incident_error)[:180], flush=True)
            try:
                await context.bot.send_message(
                    chat_id=chat.id,
                    text=creator_problem_message("What If research and script generation")
                )
            except Exception as delivery_error:
                print("What If generation-failure notice delivery failed:",
                      type(delivery_error).__name__, str(delivery_error)[:180], flush=True)
            return

        try:
            multibot_bridge.set_standalone_quota_activity(job_id, False, CREATOR_ID)
        except Exception as activity_error:
            print("What If quota activity finalization deferred:",
                  type(activity_error).__name__, str(activity_error)[:180], flush=True)
        job = whatif_pipeline.load_job(job_id)
        job.setdefault("outputs", {})["script_review_delivery_status"] = "pending"
        job["outputs"]["script_review_delivery_error"] = ""
        whatif_pipeline.save_job(job)
        try:
            await _deliver_whatif_script_review(context.bot, job_id)
        except Exception as delivery_error:
            job = whatif_pipeline.load_job(job_id)
            job.setdefault("outputs", {})["script_review_delivery_status"] = "pending"
            job["outputs"]["script_review_delivery_error"] = (
                type(delivery_error).__name__ + ": " + str(delivery_error)[:300]
            )
            whatif_pipeline.save_job(job)
            print("What If script was generated; Telegram review delivery remains pending:",
                  type(delivery_error).__name__, str(delivery_error)[:180], flush=True)

    context.application.create_task(research_task(), update=update)
    return True


async def _send_whatif_ideas(message, session):
    session_id = session["session_id"]
    ideas = session["ideas"]
    sent = 0
    for index, idea in enumerate(ideas):
        if session["states"][index] != "pending":
            continue
        title = " ".join(str(idea.get("title") or "Untitled").split())[:220]
        angle = " ".join(str(idea.get("angle") or "").split())[:1800]
        lines = [
            "STORY SUGGESTION " + str(index + 1) + " OF " + str(len(ideas)),
            "",
            title,
            "",
            "Command: /whatif",
            "Creative theme: What If",
            "",
            "One possible story direction:",
            angle or "Explore this counterfactual scenario and its plausible consequences.",
            "",
            "This is simply an idea to explore. Please choose it if it interests you, save it for later, or skip it — whichever feels right."
        ]
        idea_text = "\n".join(lines)
        if len(idea_text) > 3900:
            idea_text = idea_text[:3850] + "\n[Idea shortened to fit Telegram.]"
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Choose this idea", callback_data="whatifidea:" + session_id + ":choose:" + str(index)),
            InlineKeyboardButton("Save for later", callback_data="whatifidea:" + session_id + ":hold:" + str(index)),
            InlineKeyboardButton("Not for me", callback_data="whatifidea:" + session_id + ":skip:" + str(index)),
        ]])
        await message.reply_text(idea_text, reply_markup=keyboard, disable_web_page_preview=True)
        sent += 1
    return sent


async def whatif_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """What If alone suggests ideas; /whatif PREMISE starts direct counterfactual research."""
    message = update.effective_message
    if not allowed(update):
        await message.reply_text("This bot is not linked to your Telegram account yet. Send /request first.")
        return
    if not production_access_allowed():
        await message.reply_text("What If is temporarily unavailable. Please check /status for an update, or send /support if you'd like help.")
        return
    if not special_creator_mode_enabled("whatif"):
        await message.reply_text("The What If special mode is currently disabled for your Creator account. Please ask Admin to enable it.")
        return

    question = " ".join(context.args or []).strip()
    if question:
        if not question.casefold().startswith("what if "):
            if question.casefold().startswith("if "):
                question = question[3:].lstrip()
            question = "What if " + question
        if len(question) > 500:
            await message.reply_text("Keep the normalized What If premise within 500 characters.")
            return
        await _whatif_start_job(update, context, question)
        return

    from idea_history import latest_idea_session, save_idea_session, get_idea_session
    existing = latest_idea_session(CREATOR_ID, update.effective_user.id, update.effective_chat.id, "whatif", INBOX)
    progress = await message.reply_text(
        "I'm generating three fresh What If scenarios now. I'll send each scenario separately with its own Choose, Save, and Skip buttons."
        if existing is None else
        "Your saved What If ideas are ready. I'm resending the scenarios still awaiting your choice."
    )
    try:
        if existing is None:
            from pipeline import whatif_pipeline
            ideas = await tracked_creator_to_thread(
                "whatif_idea_discovery", whatif_pipeline.generate_ideas, CREATOR_ID, INBOX
            )
            if not isinstance(ideas, list) or not ideas:
                raise ValueError("What If idea discovery returned no usable scenarios.")
            session_id = save_idea_session(
                CREATOR_ID, update.effective_user.id, update.effective_chat.id,
                "whatif", ideas, INBOX
            )
            session = get_idea_session(
                CREATOR_ID, update.effective_user.id, update.effective_chat.id,
                "whatif", session_id, INBOX
            )
            await progress.edit_text("I've generated three What If scenarios. I'm sending them now, one message per scenario.")
        else:
            session = existing
        sent = await _send_whatif_ideas(message, session)
        if sent:
            await progress.edit_text("Your What If ideas are ready above. Choose any scenario, save it for later, or skip it.")
        else:
            await progress.edit_text("Those What If ideas have already been handled or are starting. Send /whatif for fresh scenarios.")
    except Exception as exc:
        print("What If idea discovery or delivery failed:", type(exc).__name__, str(exc)[:500], flush=True)
        try:
            await progress.edit_text(
                "I couldn't finish delivering your What If ideas just now. Any generated scenarios are saved; send /whatif again to retry without another AI call."
            )
        except Exception:
            await message.reply_text("What If idea discovery could not complete. Please try /whatif again or send /support if it continues.")

async def whatif_idea_selected(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return

    session_match = re.fullmatch(r"whatifidea:([0-9a-f]{16}):(choose|hold|skip):(\d+)", q.data or "")
    if session_match:
        from idea_history import get_idea_session, transition_idea_session_item
        session_id, action, raw_index = session_match.groups()
        index = int(raw_index)
        session = get_idea_session(
            CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif", session_id, INBOX
        )
        if session is None or not 0 <= index < len(session["ideas"]):
            await q.answer("This What If idea session could not be found. Send /whatif for fresh scenarios.", show_alert=True)
            return
        idea = session["ideas"][index]
        title = str(idea.get("title") or "").strip()
        angle = str(idea.get("angle") or "").strip()
        if not title:
            await q.answer("This scenario is invalid.", show_alert=True)
            return
        if action == "skip":
            changed = transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif",
                session_id, index, ("pending",), "skipped", INBOX
            )
            await q.answer("Scenario skipped." if changed else "This scenario has already been handled.")
            if changed:
                await q.edit_message_reply_markup(reply_markup=None)
            return
        if action == "hold":
            try:
                held_path = Path(INBOX) / "held_topics.json"
                records = json.loads(held_path.read_text(encoding="utf-8")) if held_path.is_file() else []
                if not isinstance(records, list):
                    raise ValueError("Held ideas store is invalid.")
                if not any(isinstance(item, dict) and item.get("source_type") == "whatif_idea"
                           and item.get("creator_id") == CREATOR_ID and item.get("title") == title for item in records):
                    records.append({"title": title, "premise": angle, "source_type": "whatif_idea",
                                    "creator_id": CREATOR_ID, "status": "held", "held_at": datetime.now().isoformat()})
                    held_path.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                changed = transition_idea_session_item(
                    CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif",
                    session_id, index, ("pending",), "saved", INBOX
                )
                await q.answer("Saved for later." if changed else "This scenario has already been handled.")
                if changed:
                    await q.edit_message_reply_markup(reply_markup=None)
                return
            except Exception as exc:
                await q.answer("Could not save this scenario: " + type(exc).__name__, show_alert=True)
                return
        if action != "choose":
            await q.answer("Unknown What If action.", show_alert=True)
            return
        if not production_access_allowed():
            await q.answer("Production is not authorized.", show_alert=True)
            return
        claimed = transition_idea_session_item(
            CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif",
            session_id, index, ("pending",), "starting", INBOX
        )
        if not claimed:
            await q.answer("This scenario is already being started or has been handled.")
            return
        await q.answer("Starting this What If scenario.")
        try:
            started = await _whatif_start_job(update, context, title)
        except Exception as exc:
            transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif",
                session_id, index, ("starting",), "pending", INBOX
            )
            print("What If idea start failed:", type(exc).__name__, str(exc)[:300], flush=True)
            await q.message.reply_text("I couldn't start that What If scenario yet. It is still saved; please tap Choose again.")
            return
        if started:
            transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif",
                session_id, index, ("starting",), "chosen", INBOX
            )
            await q.edit_message_reply_markup(reply_markup=None)
        else:
            transition_idea_session_item(
                CREATOR_ID, q.from_user.id, q.message.chat.id, "whatif",
                session_id, index, ("starting",), "pending", INBOX
            )
        return

    # Compatibility for older combined-list and per-idea buttons.
    if not re.match(r"^whatifidea:(?:choose|hold|skip):\d+$", q.data or ""):
        await _handle_idea_selection(update, context, "whatifidea", _whatif_start_job)
        return
    try:
        action, raw_index = q.data.rsplit(":", 2)[1:]
        index = int(raw_index)
    except (ValueError, TypeError):
        await q.answer("Invalid What If idea action.", show_alert=True)
        return
    ideas = context.user_data.get("whatif_ideas", [])
    if not isinstance(ideas, list) or not 0 <= index < len(ideas):
        await q.answer("This older scenario has expired. Send /whatif for saved scenarios.", show_alert=True)
        return
    idea = ideas[index]
    title = str(idea.get("title") or "").strip()
    angle = str(idea.get("angle") or "").strip()
    if not title:
        await q.answer("This scenario is invalid.", show_alert=True)
        return
    if action == "skip":
        await q.answer("Scenario skipped.")
        await q.edit_message_reply_markup(reply_markup=None)
        return
    if action == "hold":
        try:
            held_path = Path(INBOX) / "held_topics.json"
            records = json.loads(held_path.read_text(encoding="utf-8")) if held_path.is_file() else []
            if not isinstance(records, list):
                raise ValueError("Held ideas store is invalid.")
            if not any(isinstance(item, dict) and item.get("source_type") == "whatif_idea"
                       and item.get("title") == title for item in records):
                records.append({"title": title, "premise": angle, "source_type": "whatif_idea",
                                "creator_id": CREATOR_ID, "status": "held", "held_at": datetime.now().isoformat()})
                held_path.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            await q.answer("Saved for later.")
            await q.edit_message_reply_markup(reply_markup=None)
            return
        except Exception as exc:
            await q.answer("Could not save this scenario: " + type(exc).__name__, show_alert=True)
            return
    if action != "choose":
        await q.answer("Unknown What If action.", show_alert=True)
        return
    if not production_access_allowed():
        await q.answer("Production is not authorized.", show_alert=True)
        return
    await q.answer("Starting this What If scenario.")
    await q.edit_message_reply_markup(reply_markup=None)
    await _whatif_start_job(update, context, title)

async def _whatif_render_task(context, chat_id, job_id, queue_message=None):
    from pipeline import whatif_pipeline
    multibot_bridge.set_standalone_quota_activity(
        job_id, True, CREATOR_ID, "whatif_queue_wait"
    )
    heartbeat = asyncio.create_task(standalone_quota_heartbeat(job_id, CREATOR_ID))
    queue_monitor = (
        asyncio.create_task(_creator_queue_status_monitor(
            context.bot, chat_id, job_id, "production", queue_message, "whatif"
        )) if queue_message is not None else None
    )
    lock_handle = None
    try:
        from model_queue import model_queue_lock

        def acquire_lock():
            handle = model_queue_lock("production:video", timeout=21600)
            handle.__enter__()
            return handle

        lock_handle = await asyncio.to_thread(acquire_lock)
        # Recheck Admin policy after waiting in the shared production queue.
        if not production_access_allowed():
            raise PermissionError("Admin paused production or revoked this Creator's authorization.")
        from pipeline.approvals import require_creator_incident_clear
        require_creator_incident_clear({"creator_id": CREATOR_ID, "job_id": job_id})
        with multibot_bridge.connect() as db:
            reservation = db.execute(
                "SELECT status,creator_id FROM standalone_quota_usage WHERE job_id=?",
                (job_id,)
            ).fetchone()
        if not reservation or reservation["status"] != "running" or reservation["creator_id"] != CREATOR_ID:
            raise PermissionError("Active Admin quota reservation is missing.")

        multibot_bridge.set_standalone_quota_activity(
            job_id, True, CREATOR_ID, "whatif_special_render"
        )
        await tracked_creator_to_thread("whatif_special_render", whatif_pipeline.render_job, job_id)

        job = whatif_pipeline.load_job(job_id)
        video_path = Path(job["outputs"]["telegram_video"])
        if not video_path.is_file() or video_path.is_symlink():
            raise FileNotFoundError("Verified What If Telegram MP4 is missing.")
        job["outputs"]["review_delivery_status"] = "sending"
        whatif_pipeline.save_job(job)
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton("Approve final video", callback_data="whatif:video:approve:" + job_id),
            InlineKeyboardButton("Reject video", callback_data="whatif:video:reject:" + job_id),
        ]])
        try:
            target_chat_id = validate_creator_private_chat(CREATOR_ID, chat_id)
            with video_path.open("rb") as video_file:
                message = await context.bot.send_video(
                    chat_id=target_chat_id, video=InputFile(video_file, filename=_review_video_filename(job_id)),
                    caption=whatif_pipeline.video_review_text(job_id),
                    reply_markup=keyboard, supports_streaming=True
                )
            record_creator_delivery(
                CREATOR_ID, job_id, "review_video", target_chat_id, message
            )
            job = whatif_pipeline.load_job(job_id)
            job["outputs"]["review_delivery_status"] = "sent"
            job["outputs"]["review_delivered_at"] = datetime.now(timezone.utc).isoformat()
            whatif_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_activity(job_id, False, CREATOR_ID)
        except Exception as send_error:
            job = whatif_pipeline.load_job(job_id)
            job["outputs"]["review_delivery_status"] = "uncertain"
            job["outputs"]["review_delivery_error"] = type(send_error).__name__ + ": " + str(send_error)[:250]
            whatif_pipeline.save_job(job)
            raise RuntimeError("Final video delivery outcome is uncertain; automatic resend is disabled.") from send_error

    except Exception as exc:
        try:
            job = whatif_pipeline.load_job(job_id)
            for stage_name in ("audio", "render"):
                if job["stages"][stage_name]["status"] == "running":
                    whatif_pipeline.stage(job_id, stage_name, "failed", type(exc).__name__ + ": " + str(exc)[:600])
                    break
            delivery_uncertain = job.get("outputs", {}).get("review_delivery_status") == "uncertain"
            if not delivery_uncertain:
                multibot_bridge.set_standalone_quota_status(job_id, "failed", CREATOR_ID)
        except Exception as state_error:
            print("What If failure-state persistence failed:", type(state_error).__name__, str(state_error)[:180], flush=True)
        try:
            report_creator_problem("whatif_video_production", "What If special-workflow video rendering or delivery failed.", exc, job_id=job_id)
        except Exception as incident_error:
            print("What If production incident report failed:", type(incident_error).__name__, str(incident_error)[:180], flush=True)
        await context.bot.send_message(
            chat_id=chat_id, text=creator_problem_message("What If video production")
        )
    finally:
        if queue_monitor is not None and not queue_monitor.done():
            queue_monitor.cancel()
            try:
                await queue_monitor
            except asyncio.CancelledError:
                pass
        heartbeat.cancel()
        try:
            await heartbeat
        except asyncio.CancelledError:
            pass
        if lock_handle is not None:
            try:
                await asyncio.to_thread(lock_handle.__exit__, None, None, None)
            except Exception as unlock_error:
                print("What If production lock release failed:", type(unlock_error).__name__, flush=True)


async def whatif_script_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await _safe_callback_ack(q, context, "Not authorised.", show_alert=True)
        return
    await _safe_callback_ack(q, context, "Processing script decision…")
    _, _, decision, job_id = q.data.split(":", 3)
    from pipeline import whatif_pipeline
    if not whatif_pipeline.owns_job(job_id, CREATOR_ID):
        await _safe_callback_ack(q, context, "This What If job does not belong to this Creator.", show_alert=True)
        return
    if decision == "reject":
        try:
            job = whatif_pipeline.load_job(job_id)
            if job["stages"]["script"]["status"] != "awaiting_approval":
                raise PermissionError("Script is not awaiting approval.")
            job["overall_status"] = "script_rejected"
            whatif_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
            await _safe_callback_ack(q, context, "Script rejected.")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("What If script rejected. No narration or video was generated.")
        except Exception as exc:
            await _safe_callback_ack(q, context, str(exc)[:180], show_alert=True)
        return
    if decision != "approve":
        await _safe_callback_ack(q, context, "Unknown decision.", show_alert=True)
        return
    if not production_access_allowed():
        await _safe_callback_ack(q, context, "Admin production access is paused or unauthorized.", show_alert=True)
        return
    try:
        from pipeline.approvals import require_creator_incident_clear
        require_creator_incident_clear({"creator_id": CREATOR_ID, "job_id": job_id})
        whatif_pipeline.approve_script(job_id, CREATOR_ID)
        approved_job = whatif_pipeline.load_job(job_id)
        from pipeline.special_renderer_registry import ensure_special_renderer_available
        try:
            ensure_special_renderer_available(
                "whatif", approved_job.get("special_generator_snapshot") or "An"
            )
        except RuntimeError:
            from production_modes import production_mode_label
            mode_label = production_mode_label(
                approved_job.get("special_generator_snapshot") or "An"
            )
            await _safe_callback_ack(q, context, "Script approved; video renderer unavailable.", show_alert=True)
            await q.edit_message_text(
                "Script approved and saved. The selected renderer (" + mode_label
                + ") is not installed and verified yet, so video production was not queued. "
                  "No video production was queued. Install and verify the configured adapter, or change the workflow's code-defined generator."
            )
            return
        await _safe_callback_ack(q, context, "Script approved.")
        await q.edit_message_reply_markup(reply_markup=None)
        queue_message = None
        try:
            from pipeline.workflow_routing import video_provider_label
            renderer_label = video_provider_label(
                "whatif",
                approved_job.get("special_generator_snapshot") or "An",
                approved_job.get("video_provider_snapshot")
            )
            queue_message = await q.message.reply_text(
                "Script approved. Entering the " + renderer_label + " queue.\nJob: " + job_id
            )
        except Exception as notify_error:
            print("What If production queue notice unavailable:", type(notify_error).__name__, str(notify_error)[:180], flush=True)
        context.application.create_task(
            _whatif_render_task(context, q.message.chat_id, job_id, queue_message), update=update
        )
    except Exception as exc:
        await q.message.reply_text("What If script approval could not start production: " + str(exc)[:350])


async def whatif_video_decision(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not allowed(update):
        await q.answer("Not authorised.", show_alert=True)
        return
    _, _, decision, job_id = q.data.split(":", 3)
    from pipeline import whatif_pipeline
    if not whatif_pipeline.owns_job(job_id, CREATOR_ID):
        await q.answer("This What If job does not belong to this Creator.", show_alert=True)
        return
    try:
        job = whatif_pipeline.load_job(job_id)
        if job["stages"]["video_review"]["status"] != "awaiting_approval":
            raise PermissionError("This video is not awaiting final review.")
        if job["outputs"].get("review_delivery_status") != "sent":
            raise PermissionError("Final video delivery is not confirmed.")
        if decision == "reject":
            job["overall_status"] = "video_rejected"
            whatif_pipeline.save_job(job)
            multibot_bridge.set_standalone_quota_status(job_id, "cancelled", CREATOR_ID)
            await q.answer("Video rejected.")
            await q.edit_message_reply_markup(reply_markup=None)
            await q.message.reply_text("What If video rejected. No upload or public release was started.")
            return
        if decision != "approve" or not production_access_allowed():
            raise PermissionError("Admin policy is paused or the decision is invalid.")
        job["approvals"]["finished_video"] = True
        job["stages"]["video_review"] = {
            "status": "complete", "updated_at": datetime.now(timezone.utc).isoformat(),
            "detail": "Creator approved the final What If video."
        }
        job["overall_status"] = "finished_video_approved"
        whatif_pipeline.save_job(job)
        multibot_bridge.set_standalone_quota_status(job_id, "completed", CREATOR_ID)
        await q.answer("Final video approved.")
        await q.edit_message_reply_markup(reply_markup=None)
        await q.message.reply_text(
            "Final What If video approved. Your MP4 and reference list are above. "
            "No YouTube upload or public release was started; those actions remain separate."
        )
    except Exception as exc:
        await q.answer(str(exc)[:180], show_alert=True)


def main():
    os.makedirs(INBOX, exist_ok=True)
    if not os.path.isfile(TOKEN_FILE):
        raise FileNotFoundError("Configured Creator Bot token file does not exist: " + TOKEN_FILE)
    with open(TOKEN_FILE, "r", encoding="utf-8") as f:
        token = f.read().strip()
    if not token:
        raise ValueError("Configured Creator Bot token file is empty.")

    app = (
        Application.builder()
        .token(token)
        # Long polling uses timeout=30 below; keep its HTTP read timeout above
        # that value so the client does not abandon a healthy getUpdates poll.
        .connect_timeout(15)
        .read_timeout(30)
        .write_timeout(30)
        .pool_timeout(15)
        .get_updates_connect_timeout(15)
        .get_updates_read_timeout(45)
        .get_updates_write_timeout(30)
        .get_updates_pool_timeout(15)
        .post_init(creator_post_init)
        .post_stop(creator_post_shutdown)
        .build()
    )
    app.add_handler(TypeHandler(Update, creator_update_health), group=-2)
    app.add_handler(TypeHandler(Update, creator_incident_guard), group=-1)
    app.add_error_handler(creator_application_error)
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("trends", background_handler(show_trends, "trends")))
    app.add_handler(CommandHandler("script", background_handler(script_command, "script")))
    app.add_handler(CommandHandler("how", background_handler(how_command, "how")), group=1)
    app.add_handler(CommandHandler("why", background_handler(why_command, "why")), group=1)
    app.add_handler(CommandHandler("whatif", background_handler(whatif_command, "whatif")), group=1)
    app.add_handler(CommandHandler("whatifpending", background_handler(whatif_pending_command, "whatifpending")), group=1)
    app.add_handler(CallbackQueryHandler(background_handler(how_idea_selected, "how_idea_selected"), pattern=r"^howidea:"))
    app.add_handler(CallbackQueryHandler(background_handler(why_idea_selected, "why_idea_selected"), pattern=r"^whyidea:"))
    app.add_handler(CallbackQueryHandler(background_handler(whatif_idea_selected, "whatif_idea_selected"), pattern=r"^whatifidea:"))
    app.add_handler(CallbackQueryHandler(background_handler(how_script_decision, "how_script_decision"), pattern=r"^how:script:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(background_handler(why_script_decision, "why_script_decision"), pattern=r"^why:script:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(background_handler(how_video_decision, "how_video_decision"), pattern=r"^how:video:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(background_handler(why_video_decision, "why_video_decision"), pattern=r"^why:video:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(background_handler(whatif_script_decision, "whatif_script_decision"), pattern=r"^whatif:script:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(background_handler(whatif_video_decision, "whatif_video_decision"), pattern=r"^whatif:video:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(background_handler(refresh_trends, "refresh_trends"), pattern=r"^tr:refresh$"))
    app.add_handler(CommandHandler("held", show_held))
    app.add_handler(CallbackQueryHandler(review_held_topic, pattern=r"^ht:(pass|delete):"))
    app.add_handler(CallbackQueryHandler(review_topic, pattern=r"^tp:(pass|skip|hold):"))
    if CREATOR_ID == "creator_2":
        app.add_handler(CallbackQueryHandler(creator2_one_time_resume, pattern=r"^mvresume:"))
    app.add_handler(CallbackQueryHandler(background_handler(standalone_script_decision, "standalone_script_decision"), pattern=r"^mscript:(approve|reject):"))
    app.add_handler(CallbackQueryHandler(standalone_video_decision, pattern=r"^mvideo:approve:"))
    app.add_handler(CallbackQueryHandler(standalone_discard_decision, pattern=r"^mdiscard:"))
    app.add_handler(CallbackQueryHandler(background_handler(standalone_upload_decision, "standalone_upload_decision"), pattern=r"^mupload:approve:"))
    app.add_handler(CallbackQueryHandler(background_handler(recover_private_upload, "recover_private_upload"), pattern=r"^mrecover:upload:"))
    app.add_handler(CallbackQueryHandler(background_handler(standalone_public_decision, "standalone_public_decision"), pattern=r"^mrelease:approve:"))
    app.add_handler(CommandHandler("deliverpending", deliver_pending_reviews))
    app.add_handler(CommandHandler("request", request_access_command))
    app.add_handler(CommandHandler("status", status))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("support", support_command))
    app.add_handler(MessageHandler(filters.Regex(re.compile(r"(?i)^help$")), help_command))
    app.add_handler(CommandHandler("cmd", remote_command))
    app.add_handler(CommandHandler("save", save_draft))
    app.add_handler(CommandHandler("drafts", list_drafts))
    app.add_handler(CommandHandler("files", list_files))
    app.add_handler(CommandHandler("pending", pending_scripts))
    app.add_handler(CommandHandler("ytpending", youtube_pending))
    app.add_handler(CommandHandler("approve", approve_script))
    app.add_handler(MessageHandler(filters.Document.ALL, receive_file))
    app.add_handler(MessageHandler(filters.COMMAND, unknown))
    print("Mythveil controller is running.")
    app.run_polling(
        poll_interval=2,
        timeout=30,
        bootstrap_retries=-1,
    )


if __name__ == "__main__":
    main()
