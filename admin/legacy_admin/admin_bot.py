import os
import asyncio
import sqlite3
import subprocess
import sys
import re
import shutil
import pathlib
import time
import json
import random
import difflib
import hashlib
import secrets
import threading
import http.server
import urllib.request
import urllib.error
from telegram import Bot, Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import ApplicationBuilder, CommandHandler, ContextTypes, MessageHandler, CallbackQueryHandler, TypeHandler, filters

ENGINE_ROOT = pathlib.Path.home() / "Mythveil" / "engine"
MULTIBOT_ROOT = pathlib.Path.home() / "Mythveil" / "multibot"
if str(MULTIBOT_ROOT) not in sys.path:
    sys.path.insert(0, str(MULTIBOT_ROOT))
from telegram_runtime import background_handler
if str(ENGINE_ROOT) not in sys.path:
    sys.path.insert(0, str(ENGINE_ROOT))
from production_modes import CF, AN, AG, normalize_production_mode, production_mode_label

OWNER_ID = 0
BASE = pathlib.Path.home() / "Mythveil" / "creator"
TOKEN_FILE = pathlib.Path.home() / "hiddenwhy-admin/secrets/admin_bot_token.txt"

def allowed(update):
    return update.effective_user is not None and update.effective_user.id == OWNER_ID

def processes():
    found = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            raw = pathlib.Path(f"/proc/{pid}/cmdline").read_bytes()
            cmd = raw.replace(b"\0", b" ").decode(errors="replace")
            if "bot.py" in cmd or "run_bot.sh" in cmd:
                found.append(f"PID {pid}: {cmd[:120]}")
        except Exception:
            pass
    return found

def safe_log_tail():
    path = BASE / "bot.log"
    if not path.exists():
        return "No bot.log file found."
    lines = path.read_text(errors="replace").splitlines()[-25:]
    cleaned = []
    for line in lines:
        line = re.sub(r'(?i)(token|api[_-]?key|secret|password)(\s*[:=]\s*)\S+', r'\1\2[REDACTED]', line)
        cleaned.append(line[:350])
    # Compact only redacted diagnostic output; never rewrite prompts,
    # system instructions, active requests, schemas or production job data.
    try:
        from jarvis_context_optimizer import compact_records
        cleaned = compact_records(
            cleaned, max_records=25, max_record_chars=350
        )["records"]
    except Exception:
        pass
    return "\n".join(cleaned) or "Log is empty."

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        if (update.effective_chat and update.effective_chat.type == "private"
                and context.args and context.args[0].startswith("creator_")):
            invite = context.args[0][8:]
            try:
                secure_url = await asyncio.to_thread(registration_invite_url, invite)
                await update.effective_message.reply_text(
                    "MYTHVEIL — PRIVATE CREATOR SETUP\n\n"
                    "Your one-time invitation is valid. Continue on this secure HTTPS page to submit "
                    "your BotFather token. The token is verified directly with Telegram and is not sent "
                    "in this chat or to Admin.\n\n" + secure_url
                )
            except Exception:
                await update.effective_message.reply_text(
                    "This Creator invitation is invalid, expired, or already used. Ask Admin for a new link."
                )
        return
    await update.message.reply_text(
        "The Hidden Why Admin is online.\n\n"
        "/status - Device and process status\n"
        "/project - Project files and supervisor\n"
        "/logs - Recent production log"
    )


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    message = (
        "THE HIDDEN WHY - COMMAND GUIDE\n\n"
        "PRODUCTION BOT\n"
        "/start - Start the production bot\n"
        "/help - Show this command guide\n"
        "/status - Check bot status\n"
        "/trends - Find topic trends\n"
        "/held - View topics waiting for review\n"
        "/videos - View videos\n"
        "/failed - List archived failed jobs\n"
        "/retryfailed JOB_ID - Retry a failed job\n"
        "/deletefailed JOB_ID - Delete a failed job\n"
        "/newscript - Create a script\n"
        "/script - Script tools\n"
        "/review - Review a script\n"
        "/approve - Approve a script\n"
        "/pending - View pending scripts\n"
        "/drafts - List saved drafts\n"
        "/save - Save a draft\n"
        "/files - List received files\n"
        "/cmd - Run an authorised command\n\n"
        "MULTI-BOT ADMIN\n"
        "/creators - List registered creators and permissions\n"        "/addcreator - Privately register a new Creator Bot\n"        "/cancel - Cancel private Creator setup\n"
        "/requests - Show pending access requests\n"        "/askcreator2jobs - Ask Creator 2 about saved jobs\n"
        "/jarvis - Chat with Jarvis, request reports and approve tested changes\n"
        "/creatorpolicy ID POLICY - trusted, approval, disabled\n"
        "/grantquota ID VIDEOS - Add credits\n"
        "/queue - Show shared generation queue\n\n"
        "ADMIN BOT\n"
        "/status - Device and process status\n"
        "/project - Project files and supervisor\n"
        "/logs - Recent production log\n"
        "/adminlogs - Admin log\n"
        "/files - List safe project files\n"
        "/getfile PATH - Download an allowed project file\n\n"
        "QUEUE RULES\n"
        "Failed script jobs get one automatic retry at the end "
        "of the queue. After two failed attempts, they are archived. "
        "Video generation and publishing still require your approval."
    )
    await update.effective_message.reply_text(message)

def collect_status_report():
    from collections import Counter, defaultdict

    jobs_root = pathlib.Path.home() / "Mythveil" / "engine" / "jobs"
    control_db = pathlib.Path.home() / "Mythveil" / "multibot" / "control.db"

    creator_names = {}
    try:
        with sqlite3.connect(
            "file:" + str(control_db) + "?mode=ro", uri=True, timeout=5
        ) as db:
            creator_names = {
                str(cid): str(name)
                for cid, name in db.execute(
                    "SELECT creator_id, display_name FROM creators"
                )
            }
    except Exception:
        pass

    from datetime import datetime, timezone, timedelta

    korea_tz = timezone(timedelta(hours=9))
    today_date = datetime.now(korea_tz).date()
    overall = Counter()
    today_overall = Counter()
    provider_total = Counter()
    today_provider_total = Counter()
    creator_stats = defaultdict(Counter)
    today_creator_stats = defaultdict(Counter)

    def local_date(value):
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(korea_tz).date()
        except Exception:
            return None

    production_stages = ("script", "images", "audio_captions", "render")
    for manifest in jobs_root.glob("*/job.json"):
        try:
            job = json.loads(manifest.read_text(encoding="utf-8"))
            job_id = str(job.get("job_id") or manifest.parent.name).lower()
            if "test" in job_id:
                continue
            stages = job.get("stages") or {}
            states = [
                str((stages.get(name) or {}).get("status", "waiting"))
                for name in production_stages
            ]
            started = any(state in ("running", "complete", "failed", "approved")
                          for state in states)
            if not started:
                continue

            creator_id = str(job.get("creator_id") or "unknown")
            stats = creator_stats[creator_id]
            created_today = local_date(job.get("created_at")) == today_date

            overall["total"] += 1
            stats["total"] += 1
            if created_today:
                today_overall["total"] += 1
                today_creator_stats[creator_id]["total"] += 1

            if "running" in states:
                overall["producing"] += 1
                stats["producing"] += 1
                if created_today:
                    today_overall["producing"] += 1
                    today_creator_stats[creator_id]["producing"] += 1

            if job.get("overall_status") == "failed" or "failed" in states:
                overall["failed"] += 1
                stats["failed"] += 1
                if created_today:
                    today_overall["failed"] += 1
                    today_creator_stats[creator_id]["failed"] += 1

            image_stage = stages.get("images") or {}
            images_updated_today = local_date(image_stage.get("updated_at")) == today_date
            detail = str(image_stage.get("detail") or "")
            cloudflare = ovh = 0

            match = re.search(
                r"(\d+)\s+scene images generated:\s*"
                r"(\d+)\s+Cloudflare,\s*(\d+)\s+OVHcloud",
                detail, re.I
            )
            if match:
                cloudflare, ovh = int(match.group(2)), int(match.group(3))
            else:
                legacy = re.search(
                    r"(\d+)\s+Cloudflare scene images generated",
                    detail, re.I
                )
                if legacy:
                    cloudflare = int(legacy.group(1))

            provider_total["cloudflare"] += cloudflare
            provider_total["ovh"] += ovh
            stats["cloudflare"] += cloudflare
            stats["ovh"] += ovh

            if images_updated_today:
                today_provider_total["cloudflare"] += cloudflare
                today_provider_total["ovh"] += ovh
                today_creator_stats[creator_id]["cloudflare"] += cloudflare
                today_creator_stats[creator_id]["ovh"] += ovh

        except Exception:
            continue

    return (
        overall, provider_total, creator_stats, creator_names,
        today_overall, today_provider_total, today_creator_stats, today_date
    )


async def status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return

    usage = shutil.disk_usage(BASE)
    mem = {}
    try:
        for line in pathlib.Path("/proc/meminfo").read_text().splitlines():
            key, value = line.split(":", 1)
            if key in ("MemTotal", "MemAvailable", "SwapTotal", "SwapFree"):
                mem[key] = int(value.strip().split()[0]) // 1024
    except Exception:
        pass

    uptime = "unknown"
    try:
        seconds = float(pathlib.Path("/proc/uptime").read_text().split()[0])
        uptime = f"{seconds / 86400:.1f} days"
    except Exception:
        pass

    try:
        manufacturer = subprocess.check_output(
            ["getprop", "ro.product.manufacturer"], text=True,
            stderr=subprocess.DEVNULL, timeout=3
        ).strip()
        model = subprocess.check_output(
            ["getprop", "ro.product.model"], text=True,
            stderr=subprocess.DEVNULL, timeout=3
        ).strip()
        device = " ".join(x for x in (manufacturer, model) if x) or "Android device"
    except Exception:
        device = "Android device"

    (
        overall, providers, creator_stats, creator_names,
        today_overall, today_providers, today_creator_stats, today_date
    ) = collect_status_report()

    lines = [
        "MYTHVEIL - ADMIN STATUS",
        "",
        "DEVICE",
        f"Device: {device}",
        f"Uptime: {uptime}",
        f"Storage free: {usage.free / 1024**3:.1f} GB / {usage.total / 1024**3:.1f} GB",
        f"RAM available: {mem.get('MemAvailable', 0)} MB / {mem.get('MemTotal', 0)} MB",
        f"Swap free: {mem.get('SwapFree', 0)} MB / {mem.get('SwapTotal', 0)} MB",
        "",
        f"TODAY'S ACTIVITY ({today_date.strftime('%Y-%m-%d')} KST)",
        "VIDEO PRODUCTION - TODAY",
        f"Currently producing: {today_overall['producing']}",
        f"Failed: {today_overall['failed']}",
        f"Total production jobs: {today_overall['total']}",
        "IMAGE GENERATION - TODAY",
        f"Cloudflare: {today_providers['cloudflare']}",
        f"OVHcloud: {today_providers['ovh']}",
        f"Total tracked images: {today_providers['cloudflare'] + today_providers['ovh']}",
        "",
        "LIFETIME VIDEO PRODUCTION",
        f"Failed: {overall['failed']}",
        f"Total production jobs: {overall['total']}",
        "",
        "LIFETIME IMAGE GENERATION",
        f"Cloudflare: {providers['cloudflare']}",
        f"OVHcloud: {providers['ovh']}",
        f"Total tracked images: {providers['cloudflare'] + providers['ovh']}",
        "",
        "CREATOR ACTIVITY",
    ]

    if creator_stats:
        for creator_id in sorted(creator_stats):
            stats = creator_stats[creator_id]
            today_stats = today_creator_stats[creator_id]
            display = creator_names.get(creator_id, creator_id)
            lines.extend([
                f"{display} ({creator_id})",
                f"  Today videos: producing {today_stats['producing']} | failed {today_stats['failed']} | total {today_stats['total']}",
                f"  Today images: Cloudflare {today_stats['cloudflare']} | OVHcloud {today_stats['ovh']}",
                f"  Lifetime videos: failed {stats['failed']} | total {stats['total']}",
                f"  Lifetime images: Cloudflare {stats['cloudflare']} | OVHcloud {stats['ovh']}",
            ])
    else:
        lines.append("No production jobs found.")

    message = "\n".join(lines)
    chunks = []
    while len(message) > 3900:
        split_at = message.rfind("\n", 0, 3900)
        if split_at < 1:
            split_at = 3900
        chunks.append(message[:split_at])
        message = message[split_at:].lstrip("\n")
    if message:
        chunks.append(message)

    for chunk in chunks:
        await update.effective_message.reply_text(chunk)

async def project(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    files = ["bot.py", "run_bot.sh", "bot.log", "inbox", "videos", "backups"]
    details = []
    for name in files:
        p = BASE / name
        details.append(f"{name}: " + ("present" if p.exists() else "missing"))
    await update.message.reply_text("PRODUCTION PROJECT\n" + "\n".join(details))

async def logs(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    await update.message.reply_text(safe_log_tail()[:3900])


async def adminlogs(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    path = pathlib.Path.home() / "hiddenwhy-admin/admin.log"
    if not path.exists():
        await update.message.reply_text("Admin log not found.")
        return
    lines = path.read_text(errors="replace").splitlines()[-25:]
    await update.message.reply_text("\n".join(lines)[-3900:] or "Admin log is empty.")



SAFE_EXTENSIONS = {".py", ".txt", ".md", ".json", ".sh"}
BLOCKED_PARTS = {"secrets", "backups", ".git", "__pycache__"}

def safe_project_file(relative):
    candidate = (BASE / relative).resolve()
    try:
        candidate.relative_to(BASE.resolve())
    except ValueError:
        return None
    parts = {part.lower() for part in candidate.relative_to(BASE.resolve()).parts}
    if parts & BLOCKED_PARTS:
        return None
    name = candidate.name.lower()
    blocked_names = ("token", "secret", "credential", "oauth",
                     "password", "api_key", "apikey", "_key",
                     "account_id", "private")
    if any(word in name for word in blocked_names):
        return None
    if candidate.suffix.lower() not in SAFE_EXTENSIONS:
        return None
    if not candidate.is_file() or candidate.stat().st_size > 10 * 1024 * 1024:
        return None
    return candidate


async def list_files(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    found = []
    for folder in (BASE, BASE / "inbox", BASE / "videos"):
        if not folder.exists():
            continue
        for item in folder.iterdir():
            if item.is_file():
                rel = str(item.relative_to(BASE))
                if safe_project_file(rel):
                    found.append(rel)
    found = sorted(set(found))[:60]
    message = "SAFE PROJECT FILES\n" + ("\n".join(found) if found else "No files found.")
    await update.message.reply_text(message[:3900])


async def get_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    if not context.args:
        await update.message.reply_text("Usage: /getfile inbox/script.txt")
        return
    relative = " ".join(context.args)
    target = safe_project_file(relative)
    if target is None:
        await update.message.reply_text("File not allowed, missing, or larger than 10 MB.")
        return
    with target.open("rb") as file:
        await update.message.reply_document(document=file, filename=target.name)



PENDING_UPDATE = None
UPDATE_DIR = pathlib.Path.home() / "hiddenwhy-admin/staged"
UPDATE_DIR.mkdir(parents=True, exist_ok=True)

def update_target(relative):
    allowed_targets = {"bot.py", "video_review.py", "youtube_upload.py",
                       "youtube_auth.py"}
    if relative not in allowed_targets and not (
        relative.startswith("inbox/") and relative.endswith(".py")
    ):
        return None
    target = (BASE / relative).resolve()
    try:
        target.relative_to(BASE.resolve())
    except ValueError:
        return None
    return target

async def receive_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global PENDING_UPDATE
    if not allowed(update) or not update.message.document:
        return
    doc = update.message.document
    relative = (update.message.caption or "").strip()
    target = update_target(relative)
    if target is None or not doc.file_name.lower().endswith(".py"):
        await update.message.reply_text(
            "Upload a .py file with its target path as caption.\n"
            "Allowed examples: bot.py or inbox/script_lab.py"
        )
        return
    if doc.file_size > 2 * 1024 * 1024:
        await update.message.reply_text("File exceeds the 2 MB limit.")
        return

    staged = UPDATE_DIR / "pending_update.py"
    telegram_file = await context.bot.get_file(doc.file_id)
    await telegram_file.download_to_drive(custom_path=str(staged))

    try:
        source = staged.read_text()
        compile(source, relative, "exec")
    except Exception as exc:
        staged.unlink(missing_ok=True)
        await update.message.reply_text(f"Python validation failed:\n{exc}")
        return

    old = target.read_text(errors="replace") if target.exists() else ""
    diff = list(difflib.unified_diff(
        old.splitlines(), source.splitlines(),
        fromfile=f"current/{relative}", tofile=f"new/{relative}",
        lineterm=""
    ))
    preview = "\n".join(diff[:65]) or "No textual differences."
    if len(preview) > 3000:
        preview = preview[:3000] + "\n[Preview shortened]"
    PENDING_UPDATE = {"target": relative, "staged": str(staged)}
    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton("Approve update", callback_data="upd:yes"),
        InlineKeyboardButton("Reject", callback_data="upd:no")
    ]])
    await update.message.reply_text(
        f"UPDATE REVIEW\nTarget: {relative}\nSyntax: valid\n\n{preview}",
        reply_markup=keyboard
    )

async def approve_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global PENDING_UPDATE
    query = update.callback_query
    if not allowed(update):
        await query.answer()
        return
    await query.answer()
    if not PENDING_UPDATE:
        await query.edit_message_text("No pending update.")
        return
    if query.data == "upd:no":
        pathlib.Path(PENDING_UPDATE["staged"]).unlink(missing_ok=True)
        PENDING_UPDATE = None
        await query.edit_message_text("Update rejected. Original file unchanged.")
        return

    relative = PENDING_UPDATE["target"]
    target = update_target(relative)
    staged = pathlib.Path(PENDING_UPDATE["staged"])
    if target is None or not staged.exists():
        PENDING_UPDATE = None
        await query.edit_message_text("Update expired or target is not allowed.")
        return
    try:
        source = staged.read_text()
        compile(source, relative, "exec")
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            stamp = time.strftime("%Y%m%d_%H%M%S")
            backup_dir = BASE / "backups"
            backup_dir.mkdir(exist_ok=True)
            shutil.copy2(target, backup_dir / f"{target.name}.{stamp}.bak")
        target.write_text(source)
        staged.unlink(missing_ok=True)
        PENDING_UPDATE = None
        await query.edit_message_text(
            f"Update installed: {relative}\nBackup created if an old file existed.\n"
            "Production has NOT been restarted."
        )
    except Exception as exc:
        PENDING_UPDATE = None
        await query.edit_message_text(f"Installation failed: {exc}")



# ===== MULTI-BOT ADMIN CONTROL =====

MULTIBOT_ROOT = pathlib.Path.home() / "Mythveil" / "multibot"
CONTROL_SCRIPT = MULTIBOT_ROOT / "control.py"
CONTROL_DB = MULTIBOT_ROOT / "control.db"


async def run_admin_cli(update, script, arguments):
    if not allowed(update):
        return
    try:
        result = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, str(script), *arguments],
            cwd=str(MULTIBOT_ROOT.parent),
            capture_output=True,
            text=True,
            timeout=20,
        )
        output = (result.stdout or "") + (result.stderr or "")
        if not output.strip():
            output = "Command completed." if result.returncode == 0 else "Command failed."
        await update.effective_message.reply_text(output[-3800:])
    except subprocess.TimeoutExpired:
        await update.effective_message.reply_text("Command timed out. Check system status.")
    except Exception as exc:
        await update.effective_message.reply_text(
            "Admin command error: " + str(exc)[:500]
        )





_CREATOR_LUCK_LINES = (
    "Good luck — make today a great one!",
    "Wishing you fresh ideas and a brilliant run!",
    "Keep creating — your next great story is ahead!",
    "You've got this. Make something wonderful!",
    "Stay curious, stay creative, and good luck!",
    "One great idea can change everything — go for it!",
    "Keep your momentum going. Wishing you success!",
    "Create with confidence — the Mythveil team is cheering you on!",
    "May your next idea be your best one yet!",
    "Good luck — keep bringing your imagination to life!",
)
_CREATOR_LAST_LUCK = {}

async def notify_creator(context, creator_id, change_text, include_greeting=True):
    """Send an Admin change notice through the Creator's own Telegram bot."""
    try:
        with sqlite3.connect(f"file:{CONTROL_DB}?mode=ro", uri=True, timeout=5) as db:
            row = db.execute(
                """
                SELECT display_name,
                       COALESCE(NULLIF(requester_chat_id,''),NULLIF(telegram_chat_id,'')),
                       bot_token_file,telegram_bot_id
                FROM creators WHERE creator_id=?
                """,
                (creator_id,)
            ).fetchone()
        if not row or not row[1] or not row[2]:
            print(f"Creator notification skipped for {creator_id}: chat or bot token is not registered.")
            return False

        project_root = pathlib.Path.home() / "Mythveil"
        token_path = pathlib.Path(row[2]).expanduser()
        if not token_path.is_absolute():
            token_path = project_root / token_path
        if token_path.is_symlink():
            raise ValueError("Registered Creator token path is a symlink.")
        token_path = token_path.resolve(strict=True)
        allowed_roots = [
            (project_root / "secrets").resolve(),
            (project_root / "creators" / creator_id).resolve(),
        ]
        if not any(token_path.is_relative_to(root) for root in allowed_roots):
            raise ValueError("Registered Creator token path is outside its approved directory.")
        if not token_path.is_file():
            raise ValueError("Registered Creator token file is missing.")
        token = token_path.read_text(encoding="utf-8").strip()
        if not token:
            raise ValueError("Registered Creator token file is empty.")

        choices = [line for line in _CREATOR_LUCK_LINES
                   if line != _CREATOR_LAST_LUCK.get(creator_id)]
        import random
        luck = random.choice(choices or list(_CREATOR_LUCK_LINES))
        from telegram import Bot
        async with Bot(token=token) as creator_bot:
            actual_bot = await creator_bot.get_me()
            try:
                registered_bot_id = int(row[3])
            except (TypeError, ValueError):
                raise ValueError("Registered Creator Telegram bot ID is missing or invalid.")
            if int(actual_bot.id) != registered_bot_id:
                raise ValueError(
                    f"Creator token identity mismatch for {creator_id}: "
                    f"registered {registered_bot_id}, actual {actual_bot.id}."
                )
            message_text = (
                f"Hello {row[0]}!\n\n{change_text}\n\n{luck}"
                if include_greeting else str(change_text)
            )
            await creator_bot.send_message(
                chat_id=int(row[1]),
                text=message_text
            )
        if include_greeting:
            _CREATOR_LAST_LUCK[creator_id] = luck
        return True
    except Exception as exc:
        print(f"Creator notification failed for {creator_id}: {type(exc).__name__}")
        return False


async def send_creator2_resume_buttons(context, creator_id, job_ids):
    """Send per-job one-time RESUME buttons through the registered Creator bot."""
    try:
        with sqlite3.connect(f"file:{CONTROL_DB}?mode=ro", uri=True, timeout=5) as db:
            row = db.execute(
                """SELECT COALESCE(NULLIF(requester_chat_id,''),NULLIF(telegram_chat_id,'')),
                          bot_token_file,telegram_bot_id
                   FROM creators WHERE creator_id=?""",
                (creator_id,),
            ).fetchone()
        if not row or not row[0] or not row[1] or not row[2]:
            return False
        project_root = pathlib.Path.home() / "Mythveil"
        token_path = pathlib.Path(row[1]).expanduser()
        if not token_path.is_absolute():
            token_path = project_root / token_path
        if token_path.is_symlink():
            raise ValueError("Registered Creator token path is a symlink.")
        token_path = token_path.resolve(strict=True)
        roots = [(project_root / "secrets").resolve(),
                 (project_root / "creators" / creator_id).resolve()]
        if not any(token_path.is_relative_to(root) for root in roots) or not token_path.is_file():
            raise ValueError("Registered Creator token path is outside its approved directory.")
        token = token_path.read_text(encoding="utf-8").strip()
        if not token:
            return False
        async with Bot(token=token) as creator_bot:
            actual = await creator_bot.get_me()
            if int(actual.id) != int(row[2]):
                raise ValueError("Creator token identity mismatch.")
            for job_id in job_ids:
                keyboard = InlineKeyboardMarkup([[
                    InlineKeyboardButton("RESUME saved video", callback_data="mvresume:" + job_id)
                ]])
                await creator_bot.send_message(
                    chat_id=int(row[0]),
                    text=(
                        "One-time recovery decision for your saved video:\n"
                        + job_id
                        + "\n\nPress RESUME to continue from saved production progress. "
                          "Mythveil will validate the job and prevent duplicate active work. "
                          "No files or approvals will be discarded."
                    ),
                    reply_markup=keyboard,
                )
        return True
    except Exception as exc:
        print("Creator 2 resume button delivery failed:", type(exc).__name__, str(exc)[:180])
        return False


async def ask_creator2_jobs_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Owner-only, read-only preflight followed by a decision request to Creator 2."""
    if not allowed(update):
        return

    creator_id = "creator_2"
    target_job_ids = (
        "mv_20261107_073749_729096",
        "mv_20261107_073831_720388",
    )
    jobs_root = (pathlib.Path.home() / "Mythveil" / "engine" / "jobs").resolve()
    verified = []
    rejected = []

    try:
        with sqlite3.connect(f"file:{CONTROL_DB}?mode=ro", uri=True, timeout=5) as db:
            db.row_factory = sqlite3.Row
            for job_id in target_job_ids:
                reservation = db.execute("""
                    SELECT creator_id,status,work_active
                    FROM standalone_quota_usage WHERE job_id=?
                """, (job_id,)).fetchone()
                if (
                    not reservation
                    or reservation["creator_id"] != creator_id
                    or reservation["status"] != "running"
                    or int(reservation["work_active"] or 0) != 0
                ):
                    rejected.append(job_id + " (reservation no longer matches)")
                    continue

                folder = jobs_root / job_id
                manifest_path = folder / "job.json"
                if (
                    folder.is_symlink() or manifest_path.is_symlink()
                    or not manifest_path.is_file()
                    or manifest_path.resolve().parent != folder
                ):
                    rejected.append(job_id + " (job manifest missing or unsafe)")
                    continue

                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                stages = manifest.get("stages") or {}
                script = stages.get("script") or {}
                script_dir = folder / "script"
                script_path = script_dir / "script.json"
                if (
                    script_dir.is_symlink()
                    or manifest.get("job_id") != job_id
                    or manifest.get("creator_id") != creator_id
                    or manifest.get("overall_status") != "idea_approved"
                    or script.get("status") != "complete"
                    or not script_path.is_file()
                    or script_path.is_symlink()
                ):
                    rejected.append(job_id + " (job state changed; not sent)")
                    continue
                verified.append(job_id)

    except Exception as exc:
        await update.effective_message.reply_text(
            "Creator decision request was NOT sent. Preflight failed: "
            + type(exc).__name__
        )
        return

    if not verified:
        await update.effective_message.reply_text(
            "Creator decision request was NOT sent. No target job passed the safety checks."
            + ("\n" + "\n".join(rejected) if rejected else "")
        )
        return

    delivered = await send_creator2_resume_buttons(context, creator_id, verified)
    try:
        with sqlite3.connect(CONTROL_DB, timeout=5) as db:
            admin_audit(
                db, "creator2_one_time_resume_offer",
                json.dumps({
                    "creator_id": creator_id,
                    "job_ids": verified,
                    "rejected": rejected,
                    "telegram_accepted": bool(delivered),
                }, sort_keys=True)
            )
    except Exception as exc:
        print("Could not audit Creator 2 resume offer:", type(exc).__name__)

    if delivered:
        await update.effective_message.reply_text(
            "One-time RESUME buttons sent to Creator 2 for:\n"
            + "\n".join(verified)
            + "\nNo job was started automatically. Waiting for a button selection."
            + ("\nNot sent: " + "; ".join(rejected) if rejected else "")
        )
    else:
        await update.effective_message.reply_text(
            "Telegram delivery was NOT confirmed. No job state or files were changed. "
            "Check the Admin log and Creator registration/chat settings."
        )


def admin_audit(db, event, details):
    db.execute(
        "INSERT INTO audit(actor,event,details,created_at) VALUES(?,?,?,?)",
        (f"telegram:{OWNER_ID}", event, details, int(__import__("time").time()))
    )



NICHE_CATALOG = pathlib.Path.home() / "Mythveil" / "config" / "niche_catalog.json"

def load_niche_catalog():
    values = json.loads(NICHE_CATALOG.read_text(encoding="utf-8"))
    if not isinstance(values, list) or not values or len(values) != len(set(values)):
        raise ValueError("Invalid niche catalogue.")
    return values

def decode_creator_niches(raw):
    try:
        value = json.loads(raw or "[]")
        if isinstance(value, list):
            return [x for x in value if isinstance(x, str)]
    except (ValueError, TypeError):
        pass
    return [str(raw)] if raw else []

def creator_niche_label(raw):
    return ", ".join(decode_creator_niches(raw)) or "Not assigned"

def niche_menu_keyboard(cid, selected):
    catalog = load_niche_catalog()
    rows = []
    for start in range(0, len(catalog), 2):
        row = []
        for i in range(start, min(start + 2, len(catalog))):
            label = catalog[i]
            mark = "✓ " if label in selected else "□ "
            row.append(InlineKeyboardButton(mark + label, callback_data=f"mb:nt:{cid}:{i}"))
        rows.append(row)
    rows.append([
        InlineKeyboardButton("SAVE", callback_data=f"mb:ns:{cid}"),
        InlineKeyboardButton("CANCEL", callback_data=f"mb:nc:{cid}")
    ])
    return InlineKeyboardMarkup(rows)


def ensure_creator_special_modes_table(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS creator_special_modes (
            creator_id TEXT PRIMARY KEY REFERENCES creators(creator_id) ON DELETE CASCADE,
            how_enabled INTEGER NOT NULL DEFAULT 0 CHECK(how_enabled IN (0,1)),
            whatif_enabled INTEGER NOT NULL DEFAULT 0 CHECK(whatif_enabled IN (0,1)),
            why_enabled INTEGER NOT NULL DEFAULT 0 CHECK(why_enabled IN (0,1)),
            updated_at INTEGER NOT NULL
        )
    """)
    columns = {row[1] for row in db.execute("PRAGMA table_info(creator_special_modes)")}
    if "why_enabled" not in columns:
        db.execute("ALTER TABLE creator_special_modes ADD COLUMN why_enabled INTEGER NOT NULL DEFAULT 0 CHECK(why_enabled IN (0,1))")


def creator_special_modes_keyboard(creator_id):
    with sqlite3.connect(CONTROL_DB) as db:
        ensure_creator_special_modes_table(db)
        row = db.execute(
            "SELECT how_enabled,whatif_enabled,why_enabled FROM creator_special_modes WHERE creator_id=?",
            (creator_id,)
        ).fetchone()
    how_on, whatif_on, why_on = (bool(row[0]), bool(row[1]), bool(row[2])) if row else (False, False)
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("How: ON" if how_on else "How: OFF",
                              callback_data=f"mb:special-set:{creator_id}:how:{'off' if how_on else 'on'}")],
        [InlineKeyboardButton("WhatIf: ON" if whatif_on else "WhatIf: OFF",
                              callback_data=f"mb:special-set:{creator_id}:whatif:{'off' if whatif_on else 'on'}")],
        [InlineKeyboardButton("Why: ON" if why_on else "Why: OFF",
                              callback_data=f"mb:special-set:{creator_id}:why:{'off' if why_on else 'on'}")],
        [InlineKeyboardButton("Back to Creator", callback_data=f"mb:special-back:{creator_id}") ]
    ])


def creator_keyboard(creator_id, youtube_authorized=False, production_mode=CF, enabled=None):
    with sqlite3.connect(CONTROL_DB) as db:
        ensure_creator_special_modes_table(db)
        row = db.execute("""
            SELECT c.enabled, COALESCE(b.enabled,1),
                   (SELECT status FROM creator_deletion_requests d
                    WHERE d.creator_id=c.creator_id
                      AND d.status IN ('pending','draining','blocked')
                    ORDER BY d.deletion_id DESC LIMIT 1)
            FROM creators c LEFT JOIN bot_runtime b
              ON b.bot_key='creator:' || c.creator_id
            WHERE c.creator_id=?
        """, (creator_id,)).fetchone()
    if enabled is None:
        enabled = bool(row and row[0] and row[1])
    deletion_pending = bool(row and row[2])
    mode_label = production_mode_label(production_mode)
    rows = [
        [InlineKeyboardButton("Special modes: How / WhatIf",
                              callback_data=f"mb:special:{creator_id}")],
        [InlineKeyboardButton("Turn OFF" if enabled else "Turn ON",
                              callback_data=f"mb:lifecycle:{creator_id}:{'off' if enabled else 'on'}")],
        [InlineKeyboardButton("Niche", callback_data=f"mb:niche:{creator_id}")],
        [InlineKeyboardButton("Disable YouTube" if youtube_authorized else "Enable YouTube", callback_data=f"mb:youtube:{creator_id}")],
        [InlineKeyboardButton(f"Production Mode: {mode_label}", callback_data=f"mb:mode:{creator_id}")],
        [
            InlineKeyboardButton("Change Policy", callback_data=f"mb:policy:{creator_id}"),
            InlineKeyboardButton("Change Quota", callback_data=f"mb:quota:{creator_id}")
        ]
    ]
    if deletion_pending:
        rows.append([InlineKeyboardButton("Cancel pending DELETE", callback_data=f"mb:delete-abort:{creator_id}")])
    else:
        rows.append([InlineKeyboardButton("PERMANENT DELETE", callback_data=f"mb:delete:{creator_id}")])
    return InlineKeyboardMarkup(rows)

_CREATOR_SETUP_KEY = "private_creator_setup"

def _creator_id_from_name(name):
    value = re.sub(r"[^a-z0-9]+", "_", name.casefold()).strip("_")
    value = re.sub(r"_+", "_", value)[:42].strip("_")
    if not value:
        raise ValueError("Use a name containing letters or numbers.")
    return value



# ===== SECURE ONE-TIME CREATOR REGISTRATION =====
_REG_HTTP_SERVER = None
_REG_HTTP_THREAD = None
_REG_TUNNEL_PROCESS = None
_REG_TUNNEL_URL = None
_REG_SERVER_LOCK = threading.RLock()
_REG_PORT = 8768
_REG_INVITE_TTL = 30 * 60

_REGISTRATION_PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; form-action 'none'; base-uri 'none'">
<title>Mythveil Creator Registration</title>
<style>
body{font:16px system-ui,sans-serif;background:#10131b;color:#f3f4f6;margin:0;padding:24px}
main{max-width:460px;margin:8vh auto;background:#1b2130;padding:24px;border-radius:16px}
h1{font-size:24px;margin-top:0}p{color:#c5ccda;line-height:1.5}
label{display:block;margin:18px 0 6px}input{box-sizing:border-box;width:100%;padding:13px;border-radius:8px;border:1px solid #566078;background:#0e1320;color:white;font-size:16px}
button{margin-top:22px;width:100%;padding:14px;border:0;border-radius:8px;background:#9bc2ff;color:#111827;font-weight:700;font-size:16px}
#result{white-space:pre-wrap;margin-top:18px;color:#d7e5ff}
small{color:#aab3c5}
</style></head><body><main>
<h1>Register your Creator Bot</h1>
<p>Enter the display name and the BotFather token for the bot you own. The token is sent directly to Mythveil over HTTPS, verified with Telegram, and never shown in the Admin chat.</p>
<form id="f">
<label for="name">Creator display name</label><input id="name" maxlength="48" minlength="2" required autocomplete="organization">
<label for="bot">BotFather token</label><input id="bot" type="password" maxlength="256" required autocomplete="off" autocapitalize="off" spellcheck="false">
<button id="send" type="submit">Submit registration</button>
</form><div id="result" role="status"></div><small>This invitation is single-use and expires after 30 minutes.</small>
</main><script>
const invite=location.hash.slice(1);history.replaceState(null,"",location.pathname);
const form=document.getElementById("f"),result=document.getElementById("result"),send=document.getElementById("send");
if(!invite){form.hidden=true;result.textContent="This invitation link is missing or invalid. Ask the Admin for a new link.";}
form.addEventListener("submit",async e=>{
 e.preventDefault();send.disabled=true;result.textContent="Verifying your bot with Telegram…";
 try{
  const response=await fetch("/api/register",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({invite,display_name:document.getElementById("name").value,bot_token:document.getElementById("bot").value})});
  const data=await response.json();if(!response.ok)throw new Error(data.error||"Registration could not be completed.");
  form.hidden=true;result.textContent="Registration submitted successfully. The Admin has been notified. Your bot will not start or receive production access until Admin approval.";
 }catch(err){result.textContent=err.message;send.disabled=false;}
});
</script></body></html>"""


def registration_init_db():
    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
        db.execute("""
          CREATE TABLE IF NOT EXISTS creator_registration_invites(
            invite_hash TEXT PRIMARY KEY,
            created_at REAL NOT NULL,
            expires_at REAL NOT NULL,
            used_at REAL
          )
        """)
        db.execute("""
          CREATE TABLE IF NOT EXISTS creator_registration_pending(
            registration_id TEXT PRIMARY KEY,
            display_name TEXT NOT NULL,
            bot_id TEXT NOT NULL UNIQUE,
            bot_username TEXT,
            token_file TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending'
              CHECK(status IN ('pending','approved','denied')),
            created_at REAL NOT NULL,
            notified_at REAL,
            decided_at REAL,
            decided_by TEXT
          )
        """)
        db.execute("""
          CREATE INDEX IF NOT EXISTS idx_creator_registration_pending
          ON creator_registration_pending(status,created_at)
        """)


def _registration_handler_class():
    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = "MythveilRegistration"
        sys_version = ""

        def log_message(self, fmt, *args):
            # Never log request bodies, query strings, invite values, or credentials.
            return

        def _reply(self, status, payload, content_type="application/json; charset=utf-8"):
            raw = payload.encode("utf-8") if isinstance(payload, str) else json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Frame-Options", "DENY")
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/register":
                self._reply(200, _REGISTRATION_PAGE, "text/html; charset=utf-8")
            elif self.path == "/health":
                self._reply(200, {"status": "ok"})
            else:
                self._reply(404, {"error": "Not found."})

        def do_POST(self):
            if self.path != "/api/register":
                self._reply(404, {"error": "Not found."})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length < 2 or length > 4096:
                    raise ValueError("Invalid request size.")
                if "application/json" not in self.headers.get("Content-Type", "").lower():
                    raise ValueError("Invalid request type.")
                data = json.loads(self.rfile.read(length).decode("utf-8"))
                invite = str(data.get("invite") or "")
                display_name = str(data.get("display_name") or "").strip()
                token = str(data.get("bot_token") or "").strip()
                if not re.fullmatch(r"[A-Za-z0-9_-]{32,80}", invite):
                    raise ValueError("Invitation is invalid or expired. Ask Admin for a new link.")
                if len(display_name) < 2 or len(display_name) > 48 or any(ord(c) < 32 for c in display_name):
                    raise ValueError("Display name must be 2–48 characters.")
                if len(token) > 256 or not re.fullmatch(r"\d{5,15}:[A-Za-z0-9_-]{20,}", token):
                    raise ValueError("BotFather token format is invalid.")
                # Validate with Telegram before writing any credential to disk.
                request = urllib.request.Request(
                    "https://api.telegram.org/bot" + token + "/getMe",
                    headers={"User-Agent": "Mythveil-Creator-Registration/1.0"}
                )
                with urllib.request.urlopen(request, timeout=12) as response:
                    telegram_data = json.loads(response.read(65536).decode("utf-8"))
                result = telegram_data.get("result") or {}
                if not telegram_data.get("ok") or not result.get("is_bot") or not result.get("id"):
                    raise ValueError("Telegram did not verify this as a bot token.")
                bot_id = str(result["id"])
                username = str(result.get("username") or "")
                registration_id = secrets.token_hex(16)
                pending_dir = pathlib.Path.home() / "Mythveil" / "creators" / ".pending"
                pending_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                os.chmod(pending_dir, 0o700)
                token_path = pending_dir / (registration_id + ".token")
                fd = os.open(str(token_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    with os.fdopen(fd, "w", encoding="utf-8") as secret_file:
                        secret_file.write(token + "\n")
                        secret_file.flush()
                        os.fsync(secret_file.fileno())
                except Exception:
                    try: os.close(fd)
                    except OSError: pass
                    raise
                token_written = True
                try:
                    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
                        db.execute("BEGIN IMMEDIATE")
                        invite_hash = hashlib.sha256(invite.encode("utf-8")).hexdigest()
                        invite_row = db.execute(
                            "SELECT expires_at,used_at FROM creator_registration_invites WHERE invite_hash=?",
                            (invite_hash,)
                        ).fetchone()
                        if not invite_row or invite_row[1] is not None or float(invite_row[0]) <= time.time():
                            raise ValueError("Invitation is invalid, expired, or already used.")
                        if db.execute(
                            "SELECT 1 FROM creators WHERE telegram_bot_id=? UNION ALL "
                            "SELECT 1 FROM creator_registration_pending WHERE bot_id=? AND status='pending' LIMIT 1",
                            (bot_id, bot_id)
                        ).fetchone():
                            raise ValueError("This Telegram bot is already registered or awaiting approval.")
                        db.execute("""
                          INSERT INTO creator_registration_pending
                          (registration_id,display_name,bot_id,bot_username,token_file,status,created_at)
                          VALUES(?,?,?,?,?,'pending',?)
                        """, (registration_id, display_name, bot_id, username,
                              str(token_path), time.time()))
                        cur = db.execute(
                            "UPDATE creator_registration_invites SET used_at=? "
                            "WHERE invite_hash=? AND used_at IS NULL AND expires_at>?",
                            (time.time(), invite_hash, time.time())
                        )
                        if cur.rowcount != 1:
                            raise ValueError("Invitation was already used or expired.")
                    token_written = False
                finally:
                    if token_written:
                        token_path.unlink(missing_ok=True)
                self._reply(200, {"ok": True})
            except ValueError as exc:
                self._reply(400, {"error": str(exc)[:180]})
            except urllib.error.HTTPError:
                self._reply(400, {"error": "Telegram rejected the bot token. Check it with BotFather."})
            except Exception as exc:
                # Error class only; never return a token, URL, or request body.
                print("Creator registration request failed:", type(exc).__name__, flush=True)
                self._reply(500, {"error": "Registration could not be completed. Ask Admin for a fresh invitation."})

    return Handler


def _ensure_registration_tunnel():
    global _REG_HTTP_SERVER, _REG_HTTP_THREAD, _REG_TUNNEL_PROCESS, _REG_TUNNEL_URL
    with _REG_SERVER_LOCK:
        if _REG_TUNNEL_PROCESS is not None and _REG_TUNNEL_PROCESS.poll() is None and _REG_TUNNEL_URL:
            return _REG_TUNNEL_URL
        binary = shutil.which("cloudflared")
        if not binary:
            raise RuntimeError("cloudflared is not installed. In Termux run: pkg install cloudflared -y")
        if _REG_HTTP_SERVER is None:
            _REG_HTTP_SERVER = http.server.ThreadingHTTPServer(
                ("127.0.0.1", _REG_PORT), _registration_handler_class()
            )
            _REG_HTTP_SERVER.daemon_threads = True
            _REG_HTTP_THREAD = threading.Thread(
                target=_REG_HTTP_SERVER.serve_forever, name="mythveil-registration-http", daemon=True
            )
            _REG_HTTP_THREAD.start()
        _REG_TUNNEL_URL = None
        _REG_TUNNEL_PROCESS = subprocess.Popen(
            [binary, "tunnel", "--url", "http://127.0.0.1:" + str(_REG_PORT),
             "--no-autoupdate", "--protocol", "http2"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1
        )
        def read_tunnel_output():
            global _REG_TUNNEL_URL
            try:
                for line in _REG_TUNNEL_PROCESS.stdout:
                    match = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", line, re.I)
                    if match and not _REG_TUNNEL_URL:
                        _REG_TUNNEL_URL = match.group(0)
                        with sqlite3.connect(CONTROL_DB, timeout=10) as db:
                            db.execute(
                                "UPDATE creator_registration_invites SET expires_at=? "
                                "WHERE used_at IS NULL",
                                (time.time(),)
                            )
                    # Keep diagnostics free of any credentials and avoid logging full lines.
                    if "error" in line.casefold():
                        print("Cloudflare registration tunnel:", line.strip()[:180], flush=True)
            except Exception as exc:
                print("Cloudflare tunnel output reader:", type(exc).__name__, flush=True)
        threading.Thread(target=read_tunnel_output, name="mythveil-registration-tunnel-log", daemon=True).start()
        deadline = time.time() + 35
        while time.time() < deadline:
            if _REG_TUNNEL_URL:
                return _REG_TUNNEL_URL
            if _REG_TUNNEL_PROCESS.poll() is not None:
                break
            time.sleep(0.25)
        try:
            _REG_TUNNEL_PROCESS.terminate()
        except Exception:
            pass
        _REG_TUNNEL_PROCESS = None
        raise RuntimeError("Cloudflare Quick Tunnel did not become ready. Check cloudflared and the network, then retry /addcreator.")


def registration_create_invitation():
    registration_init_db()
    base_url = _ensure_registration_tunnel()
    invite = secrets.token_urlsafe(32)
    invite_hash = hashlib.sha256(invite.encode("utf-8")).hexdigest()
    now = time.time()
    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
        db.execute(
            "INSERT INTO creator_registration_invites(invite_hash,created_at,expires_at) VALUES(?,?,?)",
            (invite_hash, now, now + _REG_INVITE_TTL)
        )
    return invite, base_url + "/register#" + invite


def registration_invite_url(invite):
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,80}", str(invite or "")):
        raise ValueError("Invalid invitation.")
    invite_hash = hashlib.sha256(invite.encode("utf-8")).hexdigest()
    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
        row = db.execute(
            "SELECT expires_at,used_at FROM creator_registration_invites WHERE invite_hash=?",
            (invite_hash,)
        ).fetchone()
    if not row or row[1] is not None or float(row[0]) <= time.time():
        raise ValueError("Invitation is invalid, expired, or already used.")
    base_url = _REG_TUNNEL_URL
    if not base_url:
        raise ValueError("Registration tunnel is not active. Ask Admin to create a fresh link.")
    return base_url + "/register#" + invite


def stop_registration_tunnel():
    global _REG_TUNNEL_PROCESS, _REG_TUNNEL_URL, _REG_HTTP_SERVER, _REG_HTTP_THREAD
    with _REG_SERVER_LOCK:
        if _REG_TUNNEL_PROCESS is not None:
            try:
                _REG_TUNNEL_PROCESS.terminate()
                _REG_TUNNEL_PROCESS.wait(timeout=5)
            except Exception:
                try: _REG_TUNNEL_PROCESS.kill()
                except Exception: pass
            _REG_TUNNEL_PROCESS = None
        _REG_TUNNEL_URL = None
        if _REG_HTTP_SERVER is not None:
            try: _REG_HTTP_SERVER.shutdown()
            except Exception: pass
            try: _REG_HTTP_SERVER.server_close()
            except Exception: pass
            _REG_HTTP_SERVER = None
            _REG_HTTP_THREAD = None


def registration_pending_rows(limit=10):
    registration_init_db()
    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute("""
          SELECT registration_id,display_name,bot_id,bot_username,created_at
          FROM creator_registration_pending
          WHERE status='pending' AND notified_at IS NULL
          ORDER BY created_at LIMIT ?
        """, (int(limit),)).fetchall()]


def registration_mark_notified(registration_id):
    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
        db.execute(
            "UPDATE creator_registration_pending SET notified_at=? "
            "WHERE registration_id=? AND status='pending' AND notified_at IS NULL",
            (time.time(), registration_id)
        )


def registration_deny(registration_id):
    with sqlite3.connect(CONTROL_DB, timeout=10) as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT token_file,bot_id,display_name FROM creator_registration_pending "
            "WHERE registration_id=? AND status='pending'",
            (registration_id,)
        ).fetchone()
        if not row:
            raise ValueError("Registration is no longer pending.")
        db.execute(
            "DELETE FROM creator_registration_pending WHERE registration_id=? AND status='pending'",
            (registration_id,)
        )
        admin_audit(db, "creator_registration_denied",
                    f"{registration_id}; bot_id={row[1]}; display_name={row[2]}")
    pathlib.Path(row[0]).unlink(missing_ok=True)


async def registration_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or query.from_user.id != OWNER_ID:
        if query:
            await query.answer("Not authorized.", show_alert=True)
        return
    data = query.data or ""
    approval_committed = False
    created_dir = None
    destination = None
    source_token = None
    try:
        action, registration_id = data.split(":", 2)[1:]
        if not re.fullmatch(r"[a-f0-9]{32}", registration_id):
            raise ValueError("Invalid registration reference.")
        if action == "deny":
            registration_deny(registration_id)
            await query.answer("Registration denied.")
            await query.edit_message_text("Creator registration denied. The pending token file was deleted.")
            return
        if action != "approve":
            raise ValueError("Unknown registration action.")

        with sqlite3.connect(CONTROL_DB, timeout=10) as db:
            db.row_factory = sqlite3.Row
            sys.path.insert(0, str(MULTIBOT_ROOT))
            import bridge as multibot_bridge
            multibot_bridge.ensure_schema(db)
            db.execute("BEGIN IMMEDIATE")
            pending = db.execute(
                "SELECT * FROM creator_registration_pending WHERE registration_id=? AND status='pending'",
                (registration_id,)
            ).fetchone()
            if not pending:
                raise ValueError("Registration is no longer pending.")
            if db.execute(
                "SELECT 1 FROM creators WHERE telegram_bot_id=?",
                (pending["bot_id"],)
            ).fetchone():
                raise ValueError("This bot has already been registered.")
            try:
                creator_id = _creator_id_from_name(pending["display_name"])
            except ValueError:
                creator_id = "creator_" + str(pending["bot_id"])
            base_id = creator_id
            suffix = 2
            while db.execute("SELECT 1 FROM creators WHERE creator_id=?", (creator_id,)).fetchone():
                creator_id = f"{base_id}_{suffix}"
                suffix += 1
            root = pathlib.Path.home() / "Mythveil"
            creators_root = root / "creators"
            if root.is_symlink() or creators_root.is_symlink():
                raise ValueError("Creator storage path is unsafe.")
            creators_root.mkdir(mode=0o700, parents=True, exist_ok=True)
            pending_dir = (creators_root / ".pending").resolve(strict=True)
            source_token = pathlib.Path(pending["token_file"])
            if source_token.is_symlink() or source_token.resolve(strict=True).parent != pending_dir:
                raise ValueError("Pending credential path failed security validation.")
            created_dir = creators_root / creator_id
            created_dir.mkdir(mode=0o700, parents=False, exist_ok=False)
            destination = created_dir / "bot_token.txt"
            os.replace(str(source_token), str(destination))
            os.chmod(destination, 0o600)
            token_rel = pathlib.Path("creators") / creator_id / "bot_token.txt"
            now = int(time.time())
            db.execute("""
              INSERT INTO creators
              (creator_id,display_name,niche,bot_token_file,telegram_bot_id,
               telegram_chat_id,enabled,production_authorized,youtube_authorized,
               created_at,access_policy,quota_limit,quota_reset_at,production_mode,
               requester_user_id,requester_chat_id)
              VALUES(?,?,?,?,?,?,0,0,0,?,'approval',0,?,?,NULL,NULL)
            """, (
                creator_id, pending["display_name"], "[]", str(token_rel),
                pending["bot_id"], None, now, time.time(), CF
            ))
            db.execute("""
              INSERT INTO bot_runtime(bot_key,enabled,last_error)
              VALUES(?,0,'Awaiting Admin configuration and activation.')
              ON CONFLICT(bot_key) DO UPDATE SET enabled=0,last_error=excluded.last_error
            """, ("creator:" + creator_id,))
            db.execute("""
              UPDATE creator_registration_pending
              SET status='approved',decided_at=?,decided_by=?,token_file=''
              WHERE registration_id=? AND status='pending'
            """, (time.time(), "telegram:" + str(OWNER_ID), registration_id))
            admin_audit(db, "creator_registration_approved", f"{creator_id}; bot_id={pending['bot_id']}; awaiting_admin_configuration")
        approval_committed = True
        await query.answer("Creator registration approved.")
        await query.edit_message_text(
            f"REGISTRATION APPROVED\n\nName: {pending['display_name']}\n"
            f"Creator ID: {creator_id}\nBot: @{pending['bot_username'] or 'username unavailable'}\n"
            "State: OFF — no production access or YouTube permission granted.\n\n"
            "Assign the niche, quota, production policy/permissions and Cf/An/St mode below. "
            "Turn ON only when configuration is complete.",
            reply_markup=creator_keyboard(creator_id, False, CF, enabled=False)
        )
    except Exception as exc:
        if not approval_committed:
            try:
                if destination is not None and source_token is not None and destination.exists():
                    source_token.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                    os.replace(str(destination), str(source_token))
                if created_dir is not None and created_dir.exists():
                    created_dir.rmdir()
            except Exception as rollback_error:
                print("Creator registration file rollback warning:", type(rollback_error).__name__, flush=True)
        await query.answer(str(exc)[:180], show_alert=True)



async def addcreator_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    if not update.effective_chat or update.effective_chat.type != "private":
        await update.effective_message.reply_text(
            "For privacy, use /addcreator only in your private chat with the Admin Bot."
        )
        return
    try:
        invite, secure_url = await asyncio.to_thread(registration_create_invitation)
        context.user_data["_creator_registration_invite_hash"] = hashlib.sha256(invite.encode("utf-8")).hexdigest()
        admin_identity = await context.bot.get_me()
        if not admin_identity.username:
            raise RuntimeError("Admin Bot has no public username for a private setup link.")
        private_link = f"https://t.me/{admin_identity.username}?start=creator_{invite}"
        await update.effective_message.reply_text(
            "ONE-TIME CREATOR SETUP LINK\n\n"
            + private_link + "\n\n"
            "The Creator opens this link to start a private setup conversation with Mythveil, "
            "then continues to the HTTPS registration page. The invitation expires in 30 minutes and works once. "
            "The BotFather token is verified with Telegram and is never sent to this Admin chat. "
            "Admin approval is required before the bot is registered or started."
        )
    except Exception as exc:
        await update.effective_message.reply_text(
            "Secure registration link could not be created: " + str(exc)[:260]
        )

async def cancel_addcreator(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    invite_hash = context.user_data.pop("_creator_registration_invite_hash", None)
    context.user_data.pop(_CREATOR_SETUP_KEY, None)
    revoked = False
    if invite_hash:
        with sqlite3.connect(CONTROL_DB, timeout=10) as db:
            cur = db.execute(
                "UPDATE creator_registration_invites SET expires_at=? "
                "WHERE invite_hash=? AND used_at IS NULL AND expires_at>?",
                (time.time(), invite_hash, time.time())
            )
            revoked = cur.rowcount == 1
    await update.effective_message.reply_text(
        "The latest unused Creator invitation has been revoked."
        if revoked else "There is no unused Creator invitation to cancel."
    )


async def creators_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    try:
        with sqlite3.connect(f"file:{CONTROL_DB}?mode=ro", uri=True) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("""
                SELECT c.creator_id,c.display_name,c.niche,c.enabled, c.access_policy,
                       c.production_authorized,c.quota_limit,c.youtube_authorized,
                       c.production_mode, COALESCE(b.enabled,1) AS runtime_enabled,
                       b.last_seen,b.last_error,
                       (SELECT status FROM creator_deletion_requests d
                        WHERE d.creator_id=c.creator_id
                          AND d.status IN ('pending','draining','blocked')
                        ORDER BY d.deletion_id DESC LIMIT 1) AS deletion_status,
                       (SELECT last_error FROM creator_deletion_requests d
                        WHERE d.creator_id=c.creator_id
                          AND d.status IN ('pending','draining','blocked')
                        ORDER BY d.deletion_id DESC LIMIT 1) AS deletion_error
                FROM creators c LEFT JOIN bot_runtime b
                  ON b.bot_key='creator:' || c.creator_id
                ORDER BY c.creator_id
            """).fetchall()

        if not rows:
            await update.effective_message.reply_text("No creators registered.")
            return

        await update.effective_message.reply_text("REGISTERED CREATORS")
        for r in rows:
            quota = "Unlimited" if r["quota_limit"] is None else str(r["quota_limit"])
            message = (
                f'{r["display_name"]}\nID: {r["creator_id"]}\n'
                f'Niche: {creator_niche_label(r["niche"])}\nPolicy: {r["access_policy"]}\n'
                f'Bot state: {"ON" if r["enabled"] and r["runtime_enabled"] else "OFF"}\n'
                f'Runtime: {"recent heartbeat" if r["last_seen"] and time.time()-r["last_seen"] < 35 else "not confirmed online"}\n'
                f'Production authorized: {bool(r["production_authorized"])}\n'
                f'Video quota: {quota}\nYouTube authorized: {bool(r["youtube_authorized"])}\n'
                f'Production mode: {production_mode_label(r["production_mode"])}\n'
                f'Deletion: {r["deletion_status"] or "not requested"}'
                + (f' — {r["deletion_error"]}' if r["deletion_error"] else '')
            )
            await update.effective_message.reply_text(
                message, reply_markup=creator_keyboard(
                    r["creator_id"], bool(r["youtube_authorized"]), r["production_mode"]
                )
            )
    except Exception as exc:
        await update.effective_message.reply_text(
            "Could not read creator registry: " + str(exc)[:300]
        )


async def requests_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not allowed(update):
        return
    try:
        with sqlite3.connect(f"file:{CONTROL_DB}?mode=ro", uri=True) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute("""
                SELECT a.approval_id,a.creator_id,a.details,c.display_name
                FROM approvals a LEFT JOIN creators c ON c.creator_id=a.creator_id
                WHERE a.status='pending' AND a.action='production_access'
                ORDER BY a.requested_at
            """).fetchall()

        if not rows:
            await update.effective_message.reply_text("No pending production requests.")
            return

        await update.effective_message.reply_text("PENDING PRODUCTION REQUESTS")
        for r in rows:
            message = (
                f'Request #{r["approval_id"]}\n'
                f'Creator: {r["display_name"] or r["creator_id"]}\n'
                f'ID: {r["creator_id"]}\nDetails: {(r["details"] or "No details")[:250]}'
            )
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton("Approve", callback_data=f'mb:approve:{r["approval_id"]}'),
                InlineKeyboardButton("Deny", callback_data=f'mb:deny:{r["approval_id"]}')
            ]])
            await update.effective_message.reply_text(message, reply_markup=keyboard)
    except Exception as exc:
        await update.effective_message.reply_text(
            "Could not read requests: " + str(exc)[:300]
        )


async def multibot_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if query.from_user.id != OWNER_ID:
        await query.answer("Not authorized.", show_alert=True)
        return

    data = query.data or ""

    try:
        drafts = context.application.bot_data.setdefault("niche_drafts", {})

        if data.startswith("mb:delete-abort:"):
            cid = data[len("mb:delete-abort:"):]
            with sqlite3.connect(CONTROL_DB) as db:
                db.execute("BEGIN IMMEDIATE")
                cur = db.execute("""
                    UPDATE creator_deletion_requests SET status='cancelled',
                      last_error='Cancelled by Admin before cleanup.'
                    WHERE creator_id=? AND status IN ('pending','draining','blocked')
                """, (cid,))
                if not cur.rowcount:
                    raise ValueError("No active deletion request exists.")
                admin_audit(db, "creator_deletion_cancelled", cid)
            await query.answer("Deletion cancelled.")
            await query.edit_message_text(
                f"Deletion cancelled for {cid}. The bot remains OFF; use ON when ready.",
                reply_markup=creator_keyboard(cid)
            )
            return

        if data.startswith("mb:delete-confirm:"):
            cid = data[len("mb:delete-confirm:"):]
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid):
                raise ValueError("Invalid creator ID.")
            with sqlite3.connect(CONTROL_DB) as db:
                db.execute("BEGIN IMMEDIATE")
                if not db.execute("SELECT 1 FROM creators WHERE creator_id=?", (cid,)).fetchone():
                    raise ValueError("Creator not found.")
                db.execute("""
                    INSERT INTO creator_deletion_requests
                    (creator_id,requested_by,requested_at,status)
                    VALUES(?,?,?,'pending')
                """, (cid, f"telegram:{OWNER_ID}", int(time.time())))
                db.execute("UPDATE creators SET enabled=0 WHERE creator_id=?", (cid,))
                db.execute("""
                    INSERT INTO bot_runtime(bot_key,enabled,last_error)
                    VALUES(?,0,'Permanent deletion requested; waiting for safe drain.')
                    ON CONFLICT(bot_key) DO UPDATE SET
                      enabled=0,last_error=excluded.last_error
                """, ("creator:" + cid,))
                admin_audit(db, "creator_permanent_deletion_requested", cid)
            await query.answer("Deletion queued.")
            await query.edit_message_text(
                f"DELETE QUEUED: {cid}\nSupervisor will drain work, verify the process is gone, then remove only verified creator-owned data. Shared engine files are protected."
            )
            return

        if data.startswith("mb:delete-cancel:"):
            cid = data[len("mb:delete-cancel:"):]
            await query.answer("Deletion cancelled.")
            await query.edit_message_text(
                f"Deletion was not requested for {cid}.",
                reply_markup=creator_keyboard(cid)
            )
            return

        if data.startswith("mb:delete:"):
            cid = data[len("mb:delete:"):]
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid):
                raise ValueError("Invalid creator ID.")
            with sqlite3.connect(CONTROL_DB) as db:
                if not db.execute("SELECT 1 FROM creators WHERE creator_id=?", (cid,)).fetchone():
                    raise ValueError("Creator not found.")
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("YES — PERMANENTLY DELETE", callback_data=f"mb:delete-confirm:{cid}")],
                [InlineKeyboardButton("Cancel", callback_data=f"mb:delete-cancel:{cid}")]
            ])
            await query.answer("Confirm permanent deletion.")
            await query.edit_message_text(
                f"PERMANENTLY DELETE {cid}?\n\nThis removes its dedicated data directory, verified token file, owned job folders and creator-specific database records. This cannot be undone. Shared Creator code and other creators' data are excluded.",
                reply_markup=keyboard
            )
            return

        if data.startswith("mb:special:"):
            cid = data[len("mb:special:"):]
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid):
                raise ValueError("Invalid creator ID.")
            with sqlite3.connect(CONTROL_DB) as db:
                ensure_creator_special_modes_table(db)
                if not db.execute("SELECT 1 FROM creators WHERE creator_id=?", (cid,)).fetchone():
                    raise ValueError("Creator not found.")
            await query.answer()
            await query.edit_message_text(
                f"Special modes for {cid}:\nEnable How, WhatIf and Why independently. All three inherit this Creator's Admin-assigned Cf/An/St production mode; each new job freezes that assignment.",
                reply_markup=creator_special_modes_keyboard(cid)
            )
            return

        if data.startswith("mb:special-back:"):
            cid = data[len("mb:special-back:"):]
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute(
                    "SELECT youtube_authorized,production_mode FROM creators WHERE creator_id=?",
                    (cid,)
                ).fetchone()
            if not row:
                raise ValueError("Creator not found.")
            await query.answer()
            await query.edit_message_text(
                f"Creator: {cid}",
                reply_markup=creator_keyboard(cid, bool(row[0]), row[1])
            )
            return

        if data.startswith("mb:special-set:"):
            parts = data.split(":")
            if len(parts) != 5:
                raise ValueError("Invalid special-mode setting.")
            _, _, cid, mode, action = parts
            if (not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid)
                    or mode not in ("how", "whatif", "why") or action not in ("on", "off")):
                raise ValueError("Invalid special-mode setting.")
            column = {"how": "how_enabled", "whatif": "whatif_enabled", "why": "why_enabled"}[mode]
            enabled_value = 1 if action == "on" else 0
            with sqlite3.connect(CONTROL_DB) as db:
                db.execute("BEGIN IMMEDIATE")
                ensure_creator_special_modes_table(db)
                if not db.execute("SELECT 1 FROM creators WHERE creator_id=?", (cid,)).fetchone():
                    raise ValueError("Creator not found.")
                db.execute(
                    "INSERT INTO creator_special_modes(creator_id,how_enabled,whatif_enabled,why_enabled,updated_at) "
                    "VALUES(?,?,?,?,?) ON CONFLICT(creator_id) DO UPDATE SET "
                    + column + "=excluded." + column + ",updated_at=excluded.updated_at",
                    (cid, enabled_value if mode == "how" else 0,
                     enabled_value if mode == "whatif" else 0,
                     enabled_value if mode == "why" else 0, int(time.time()))
                )
                admin_audit(db, "creator_special_mode_" + mode + "_" + action, cid)
            if action == "on":
                guide = (
                    "SPECIAL MODE ENABLED: HOW\n"
                    "Use /how to receive three explanatory story ideas, then choose, save, or skip one. "
                    "You can also use /how followed by a topic to start directly. "
                    "How explains how a real mechanism, process, or discovery works. New How jobs inherit your Admin-assigned Cf/An/St mode and freeze it when the job starts."
                    if mode == "how" else
                    "SPECIAL MODE ENABLED: WHAT IF\n"
                    "Use /whatif to receive three counterfactual scenarios, then choose, save, or skip one. "
                    "You can also use /whatif followed by a premise. "
                    "What If explores a clearly framed hypothetical and its plausible consequences. New WhatIf jobs inherit your Admin-assigned Cf/An/St mode and freeze it when the job starts."
                    if mode == "whatif" else
                    "SPECIAL MODE ENABLED: WHY\n"
                    "Use /why to receive three evidence-led Why ideas, then choose, save, or skip one. "
                    "You can also use /why followed by a question about a real event, behaviour or pattern. "
                    "Why investigates evidence-backed causes, origins, mechanisms and competing explanations. New Why jobs inherit your Admin-assigned Cf/An/St mode and freeze it when the job starts."
                )
            else:
                guide = f"The {mode.title()} special mode has been disabled for your Creator account. Its command is unavailable until Admin enables it again."
            delivered = await notify_creator(context, cid, guide, include_greeting=False)
            await query.answer("Setting saved; creator notified." if delivered else "Setting saved; notification could not be delivered.", show_alert=not delivered)
            await query.edit_message_text(
                f"{cid} — {mode.title()} is {'ON' if enabled_value else 'OFF'}.\n"
                + ("Creator notification sent." if delivered else "WARNING: Creator notification was not delivered."),
                reply_markup=creator_special_modes_keyboard(cid)
            )
            return

        if data.startswith("mb:lifecycle:"):
            rest = data[len("mb:lifecycle:"):]
            cid, action = rest.rsplit(":", 1)
            if action not in ("on", "off") or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid):
                raise ValueError("Invalid creator lifecycle action.")
            enabled = 1 if action == "on" else 0
            with sqlite3.connect(CONTROL_DB) as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT creator_id FROM creators WHERE creator_id=?", (cid,)
                ).fetchone()
                if not row:
                    raise ValueError("Creator not found.")
                if enabled and db.execute("""
                    SELECT 1 FROM creator_deletion_requests
                    WHERE creator_id=? AND status IN ('pending','draining','blocked')
                    LIMIT 1
                """, (cid,)).fetchone():
                    raise ValueError("Permanent deletion is already pending; ON is locked.")
                db.execute("UPDATE creators SET enabled=? WHERE creator_id=?", (enabled, cid))
                db.execute("""
                    INSERT INTO bot_runtime(bot_key,enabled,last_error)
                    VALUES(?,?,?)
                    ON CONFLICT(bot_key) DO UPDATE SET
                      enabled=excluded.enabled,
                      last_error=excluded.last_error
                """, ("creator:" + cid, enabled,
                      "Disabled by Admin; waiting for Supervisor shutdown." if not enabled else None))
                admin_audit(db, "creator_bot_turned_" + action, cid)
            await notify_creator(
                context, cid,
                "Your Mythveil Creator Bot has been turned " + ("ON" if enabled else "OFF") + "."
            )
            await query.answer("Creator will start on the next Supervisor check." if enabled
                               else "Creator disabled; Supervisor will stop it after active work drains.")
            await query.edit_message_text(
                f"{cid} bot state set to {'ON' if enabled else 'OFF'}.\n"
                "Production authorization and quota were not changed.",
                reply_markup=creator_keyboard(cid)
            )
            return

        if data.startswith("jrv:apply:"):
            _, _, proposal_id, digest_prefix = data.split(":", 3)
            sys.path.insert(0, str(pathlib.Path.home() / "Mythveil" / "multibot"))
            from multibot import jarvis_operations as mythveil_jarvis_operations
            proposal = mythveil_jarvis_operations.get_proposal(proposal_id)
            with mythveil_jarvis_operations.connect() as jarvis_db:
                event_row = jarvis_db.execute(
                    "SELECT event_id FROM jarvis_proposals WHERE proposal_id=?",
                    (proposal_id,),
                ).fetchone()
            if not event_row:
                raise ValueError("The incident linked to this proposal no longer exists.")
            event_id = event_row["event_id"]
            if not proposal or not proposal["patch_sha256"].startswith(digest_prefix):
                raise ValueError("This repair proposal expired or its approval hash no longer matches.")
            try:
                result = mythveil_jarvis_operations.apply_proposal(
                    proposal_id, query.from_user.id, proposal["patch_sha256"]
                )
            except Exception as repair_error:
                keyboard = InlineKeyboardMarkup([
                    [InlineKeyboardButton(
                        "I'll handle it — keep incident open",
                        callback_data=f"jrv:ack:{event_id}"
                    )],
                    [InlineKeyboardButton(
                        "Verify technical recovery",
                        callback_data=f"jrv:verify:{event_id}"
                    )],
                ])
                await query.answer("Jarvis repair did not verify.", show_alert=True)
                await query.edit_message_text(
                    f"JARVIS REPAIR NOT VERIFIED: {proposal_id}\n"
                    f"Repair: {proposal['title']}\n"
                    f"Failure: {type(repair_error).__name__}: {str(repair_error)[:500]}\n"
                    "The incident remains open and the Creator remains paused. "
                    "Only manual handoff or independent verification is available now.",
                    reply_markup=keyboard,
                )
                return
            await query.answer("Repair applied and independently verified.")
            await query.edit_message_text(
                f"JARVIS REPAIR VERIFIED: {proposal_id}\n"
                f"Repair: {proposal['title']}\n"
                f"Result: {result.get('result', 'verified')}\n"
                f"Creator resume queued: {'yes' if result.get('resume_queued', True) else 'no — other incidents remain open'}"
            )
            return

        if data.startswith("jrv:resume:"):
            event_id = data[len("jrv:resume:"):]
            sys.path.insert(0, str(pathlib.Path.home() / "Mythveil" / "multibot"))
            from multibot import jarvis_operations as mythveil_jarvis_operations
            with mythveil_jarvis_operations.connect() as db:
                row = db.execute("""
                  SELECT e.source_incident_id,e.status,i.status AS incident_status,
                         i.owner_resumed_at
                  FROM jarvis_events e
                  LEFT JOIN support_incidents i ON i.incident_id=e.source_incident_id
                  WHERE e.event_id=?
                """, (event_id,)).fetchone()
            if (not row or row["status"] == "resolved"
                    or not row["source_incident_id"]
                    or row["incident_status"] != "open"
                    or row["owner_resumed_at"] is not None):
                raise ValueError("This event has no eligible open incident for owner resume.")
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton(
                    "CONFIRM — resume access, keep incident open",
                    callback_data=f"jrv:resume-confirm:{event_id}"
                )],
                [InlineKeyboardButton(
                    "Cancel",
                    callback_data=f"jrv:resume-cancel:{event_id}"
                )],
            ])
            await query.answer("Confirm the exact incident owner-resume override.")
            await query.edit_message_text(
                f"OWNER RESUME CONFIRMATION: {event_id}\n"
                "This restores Creator production access only after the exact reservation safety checks pass. "
                "The support incident remains OPEN and NOT VERIFIED; Jarvis monitoring continues. "
                "Any active/queued work, unrelated reservation, or other unoverridden open incident blocks this action.",
                reply_markup=keyboard,
            )
            return

        if data.startswith("jrv:resume-confirm:"):
            event_id = data[len("jrv:resume-confirm:"):]
            sys.path.insert(0, str(pathlib.Path.home() / "Mythveil" / "multibot"))
            from multibot import jarvis_operations as mythveil_jarvis_operations
            import bridge as mythveil_bridge
            with mythveil_jarvis_operations.connect() as db:
                row = db.execute("""
                  SELECT source_incident_id,status FROM jarvis_events WHERE event_id=?
                """, (event_id,)).fetchone()
            if not row or row["status"] == "resolved" or not row["source_incident_id"]:
                raise ValueError("The exact unresolved support incident is unavailable.")
            result = mythveil_bridge.owner_resume_incident_exact(
                row["source_incident_id"], query.from_user.id
            )
            await query.answer("Creator access resume recorded; incident remains unverified.")
            await query.edit_message_text(
                f"OWNER RESUME RECORDED: {event_id}\n"
                f"Creator: {result['creator_id']}\n"
                "Incident status: OPEN — NOT VERIFIED. "
                "Creator production access is restored for this exact owner-approved incident; no incident resolution or recovery verification was recorded. Jarvis monitoring continues."
            )
            return

        if data.startswith("jrv:resume-cancel:"):
            event_id = data[len("jrv:resume-cancel:"):]
            await query.answer("Owner resume cancelled.")
            await query.edit_message_text(
                f"OWNER RESUME CANCELLED: {event_id}\n"
                "The incident remains open and no access override was recorded."
            )
            return

        if data.startswith("jrv:ack:"):
            event_id = data[len("jrv:ack:"):]
            sys.path.insert(0, str(pathlib.Path.home() / "Mythveil" / "multibot"))
            from multibot import jarvis_operations as mythveil_jarvis_operations
            mythveil_jarvis_operations.acknowledge_event(event_id, query.from_user.id)
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    "Verify technical recovery",
                    callback_data=f"jrv:verify:{event_id}"
                )
            ]])
            await query.answer("Owner handoff recorded; incident remains open.")
            await query.edit_message_text(
                f"OWNER HANDOFF RECORDED: {event_id}\n"
                "The incident remains open and the Creator remains paused. "
                "When you finish the repair, use Verify solved.",
                reply_markup=keyboard,
            )
            return

        if data.startswith("jrv:owner-resolve:"):
            event_id = data[len("jrv:owner-resolve:"):]
            sys.path.insert(0, str(pathlib.Path.home() / "Mythveil" / "multibot"))
            from multibot import jarvis_operations as mythveil_jarvis_operations
            import bridge as mythveil_bridge
            with mythveil_jarvis_operations.connect() as db:
                event_row = db.execute(
                    "SELECT source_incident_id,status,creator_id,phase FROM jarvis_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
            if not event_row or event_row["status"] == "resolved" or not event_row["source_incident_id"]:
                raise ValueError("This owner-assertion action requires an open exact Jarvis event.")
            source_id = str(event_row["source_incident_id"])
            if (source_id.startswith("jarvis-change:")
                    and event_row["phase"] == "engineering_runtime"
                    and event_row["creator_id"] in (None, "", "SYSTEM")):
                mythveil_jarvis_operations.complete_event_owner_confirmed(
                    event_id, source_id, actor_id=query.from_user.id
                )
                await query.answer("SYSTEM event acknowledged; recovery remains unverified.")
                await query.edit_message_text(
                    f"SYSTEM EVENT ACKNOWLEDGED: {event_id}\n"
                    f"Jarvis change: {source_id.split(':', 1)[1]}\n"
                    "The owner acknowledgement closed this Jarvis notification only. "
                    "It did not verify runtime recovery, create a support incident, resume a Creator, "
                    "or authorize deployment. Run the exact postcondition checks before marking the change recovered."
                )
                return
            result = mythveil_bridge.admin_confirm_incident_resolved_exact(
                source_id, query.from_user.id
            )
            mythveil_jarvis_operations.complete_event_owner_confirmed(
                event_id, source_id, actor_id=query.from_user.id
            )
            await query.answer("Owner assertion recorded; not independently verified.")
            await query.edit_message_text(
                f"OWNER ASSERTION ONLY: {event_id}\n"
                f"Creator: {result['creator_id']}\n"
                f"Job: {result.get('job_id') or 'Not supplied'}\n"
                "The incident was closed by explicit owner assertion, not by technical verification.\n"
                f"Creator notification queued: {'yes' if result['resume_queued'] else 'no — another open incident still blocks this Creator'}\n"
                "Failed video-production jobs are permanently retired and are never resumed. "
                "The Creator must submit a new job. "
                "Private upload and public release approvals remain unchanged."
            )
            return

        if data.startswith("jrv:verify:"):
            event_id = data[len("jrv:verify:"):]
            sys.path.insert(0, str(pathlib.Path.home() / "Mythveil" / "multibot"))
            from multibot import jarvis_operations as mythveil_jarvis_operations
            import bridge as mythveil_bridge
            with mythveil_jarvis_operations.connect() as db:
                event_row = db.execute(
                    "SELECT source_incident_id,status,phase FROM jarvis_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
            if not event_row:
                raise ValueError("This Jarvis event no longer exists.")
            if event_row["status"] == "resolved" and event_row["phase"] != "process_health":
                raise ValueError("This Jarvis event is already resolved.")

            try:
                result = mythveil_jarvis_operations.verify_manual_resolution(
                    event_id, query.from_user.id
                )
            except Exception as verify_error:
                keyboard_rows = [
                    [InlineKeyboardButton(
                        "I'll handle it — keep incident open",
                        callback_data=f"jrv:ack:{event_id}"
                    )]
                ]
                if event_row["source_incident_id"]:
                    keyboard_rows.append([InlineKeyboardButton(
                        "Owner confirms fixed (unverified)",
                        callback_data=f"jrv:owner-resolve:{event_id}"
                    )])
                keyboard = InlineKeyboardMarkup(keyboard_rows)
                await query.answer("Jarvis could not independently verify recovery.", show_alert=True)
                await query.edit_message_text(
                    f"NOT VERIFIED: {event_id}\n"
                    f"Reason: {type(verify_error).__name__}: {str(verify_error)[:700]}\n"
                    "The incident remains open; no Creator resume was queued.",
                    reply_markup=keyboard,
                )
                return
            await query.answer("Recovery independently verified.")
            await query.edit_message_text(
                f"INDEPENDENT RECOVERY VERIFIED: {event_id}\n"
                f"Result: {result.get('result', 'verified')}\n"
                f"Creator resume queued: {'yes' if result.get('resume_queued') else 'no'}"
            )
            return

        if data.startswith("mb:mode:"):
            cid = data[len("mb:mode:"):]
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute(
                    "SELECT production_mode FROM creators WHERE creator_id=?",
                    (cid,)
                ).fetchone()
            if not row:
                raise ValueError("Creator not found.")
            current = normalize_production_mode(row[0] or CF)
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton(("✓ " if current == CF else "") + "Cf production",
                                      callback_data=f"mb:mode-set:{cid}:cf")],
                [InlineKeyboardButton(("✓ " if current == AN else "") + "An production",
                                      callback_data=f"mb:mode-set:{cid}:an")],
                [InlineKeyboardButton(("✓ " if current == AG else "") + "St (StickStage) production",
                                      callback_data=f"mb:mode-set:{cid}:st")]
            ])
            await query.answer()
            await query.edit_message_text(
                f"Admin production assignment for {cid}:",
                reply_markup=keyboard
            )
            return

        if data.startswith("mb:mode-set:"):
            cid, mode = data[len("mb:mode-set:"):].rsplit(":", 1)
            mode = normalize_production_mode(mode)  # also accepts legacy callback values during rollout
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute(
                    "SELECT youtube_authorized FROM creators WHERE creator_id=?",
                    (cid,)
                ).fetchone()
                if not row:
                    raise ValueError("Creator not found.")
                db.execute(
                    "UPDATE creators SET production_mode=? WHERE creator_id=?",
                    (mode, cid)
                )
                admin_audit(db, "creator_production_mode_changed", f"{cid}: {mode}")
                youtube = bool(row[0])
            await notify_creator(context, cid, f"Your production mode has been changed to {production_mode_label(mode)}.")
            await query.answer("Production assignment saved.")
            await query.edit_message_text(
                f"{cid} assigned to {production_mode_label(mode)} production.",
                reply_markup=creator_keyboard(cid, youtube, mode)
            )
            return

        if data.startswith("mb:youtube:"):
            cid = data[len("mb:youtube:"):]
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute(
                    "SELECT youtube_authorized FROM creators WHERE creator_id=?",
                    (cid,)
                ).fetchone()
                if not row:
                    raise ValueError("Creator not found.")
                enabled = 0 if int(row[0] or 0) else 1
                db.execute(
                    "UPDATE creators SET youtube_authorized=? WHERE creator_id=?",
                    (enabled, cid)
                )
                admin_audit(db, "creator_youtube_authorization_changed",
                            f"{cid}: {bool(enabled)}")
            await notify_creator(context, cid, "YouTube publishing permission has been " + ("enabled" if enabled else "disabled") + " by Admin.")
            await query.answer("YouTube permission enabled." if enabled else "YouTube permission disabled.")
            await query.edit_message_text(
                f"{cid} YouTube authorization: {'ENABLED' if enabled else 'DISABLED'}",
                reply_markup=creator_keyboard(cid, bool(enabled))
            )
            return

        if data.startswith("mb:niche:"):
            cid = data[len("mb:niche:"):]
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute("SELECT niche FROM creators WHERE creator_id=?", (cid,)).fetchone()
            if not row:
                raise ValueError("Creator not found.")
            catalog = load_niche_catalog()
            drafts[cid] = [x for x in decode_creator_niches(row[0]) if x in catalog][:4]
            await query.answer()
            await query.edit_message_text(
                f"Choose 1–4 niches for {cid}. Selected: {len(drafts[cid])}/4",
                reply_markup=niche_menu_keyboard(cid, drafts[cid]))
            return

        if data.startswith("mb:nt:"):
            cid, number = data[len("mb:nt:"):].rsplit(":", 1)
            catalog = load_niche_catalog()
            if not number.isdigit() or not 0 <= int(number) < len(catalog):
                raise ValueError("Invalid niche.")
            if cid not in drafts:
                with sqlite3.connect(CONTROL_DB) as db:
                    row = db.execute("SELECT niche FROM creators WHERE creator_id=?", (cid,)).fetchone()
                if not row:
                    raise ValueError("Creator not found.")
                drafts[cid] = [x for x in decode_creator_niches(row[0]) if x in catalog][:4]
            selected = drafts[cid]
            choice = catalog[int(number)]
            if choice in selected:
                selected.remove(choice)
            elif len(selected) >= 4:
                await query.answer("Maximum four niches.", show_alert=True)
                return
            else:
                selected.append(choice)
            await query.answer()
            await query.edit_message_text(
                f"Choose 1–4 niches for {cid}. Selected: {len(selected)}/4",
                reply_markup=niche_menu_keyboard(cid, selected))
            return

        if data.startswith("mb:ns:"):
            cid = data[len("mb:ns:"):]
            selected = drafts.get(cid, [])
            if not 1 <= len(selected) <= 4:
                raise ValueError("Select between one and four niches.")
            with sqlite3.connect(CONTROL_DB) as db:
                if not db.execute("SELECT 1 FROM creators WHERE creator_id=?", (cid,)).fetchone():
                    raise ValueError("Creator not found.")
                db.execute("UPDATE creators SET niche=? WHERE creator_id=?",
                           (json.dumps(selected, ensure_ascii=False), cid))
                admin_audit(db, "creator_niches_changed", f"{cid}: {', '.join(selected)}")
            drafts.pop(cid, None)
            await notify_creator(
                context, cid,
                "Your content niche selection has been updated to: " + ", ".join(selected) + "."
            )
            await query.answer("Niches saved.")
            await query.edit_message_text("Saved niches for " + cid + ":\n" + "\n".join(selected))
            return

        if data.startswith("mb:nc:"):
            cid = data[len("mb:nc:"):]
            drafts.pop(cid, None)
            await query.answer("Cancelled.")
            await query.edit_message_text("Niche changes cancelled for " + cid + ".")
            return

        if data.startswith("mb:policy:"):
            cid = data[len("mb:policy:"):]
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("Trusted", callback_data=f"mb:pol:{cid}:trusted")],
                [InlineKeyboardButton("Approval Required", callback_data=f"mb:pol:{cid}:approval")],
                [InlineKeyboardButton("Disabled", callback_data=f"mb:pol:{cid}:disabled")]
            ])
            await query.answer()
            await query.edit_message_text(f"Choose policy for {cid}:", reply_markup=keyboard)
            return

        if data.startswith("mb:quota:"):
            cid = data[len("mb:quota:"):]
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute("SELECT access_policy FROM creators WHERE creator_id=?", (cid,)).fetchone()
            if not row:
                raise ValueError("Creator not found.")
            buttons = [
                [InlineKeyboardButton(str(n), callback_data=f"mb:q:{cid}:{n}") for n in range(1, 6)],
                [InlineKeyboardButton(str(n), callback_data=f"mb:q:{cid}:{n}") for n in range(6, 11)]
            ]
            if row[0] != "disabled":
                buttons.append([InlineKeyboardButton("Unlimited", callback_data=f"mb:q:{cid}:unlimited")])
            await query.answer()
            await query.edit_message_text(f"Choose quota for {cid}:", reply_markup=InlineKeyboardMarkup(buttons))
            return

        if data.startswith("mb:pol:"):
            rest = data[len("mb:pol:"):]
            cid, policy = rest.rsplit(":", 1)
            if policy not in ("trusted", "approval", "disabled"):
                raise ValueError("Invalid policy.")
            with sqlite3.connect(CONTROL_DB) as db:
                exists = db.execute("SELECT 1 FROM creators WHERE creator_id=?", (cid,)).fetchone()
                if not exists:
                    raise ValueError("Creator not found.")
                if policy == "trusted":
                    db.execute("UPDATE creators SET access_policy='trusted',production_authorized=1 WHERE creator_id=?", (cid,))
                else:
                    db.execute("UPDATE creators SET access_policy=?,production_authorized=0 WHERE creator_id=?", (policy, cid))
                admin_audit(db, "creator_policy_changed", f"{cid}: {policy}")
            policy_label = {"trusted": "Trusted (unlimited access)", "approval": "Approval required", "disabled": "Disabled"}[policy]
            await notify_creator(context, cid, f"Your production access policy has been changed to: {policy_label}.")
            await query.answer("Policy updated.")
            await query.edit_message_text(f"{cid} policy changed to {policy}.")
            return

        if data.startswith("mb:q:"):
            rest = data[len("mb:q:"):]
            cid, choice = rest.rsplit(":", 1)
            with sqlite3.connect(CONTROL_DB) as db:
                row = db.execute("SELECT access_policy FROM creators WHERE creator_id=?", (cid,)).fetchone()
                if not row:
                    raise ValueError("Creator not found.")
                if row[0] == "disabled":
                    raise ValueError("Creator is disabled.")
                if choice == "unlimited":
                    if row[0] == "disabled":
                        raise ValueError("Disabled creators cannot receive a quota.")
                    quota = None
                else:
                    if not choice.isdigit() or not 1 <= int(choice) <= 10:
                        raise ValueError("Quota must be 1–10.")
                    quota = int(choice)
                    db.execute("""
                        CREATE TABLE IF NOT EXISTS standalone_quota_usage(
                            job_id TEXT PRIMARY KEY,
                            creator_id TEXT NOT NULL,
                            status TEXT NOT NULL CHECK(
                                status IN ('running','completed','failed','cancelled')
                            ),
                            enqueued_at REAL NOT NULL,
                            updated_at REAL NOT NULL
                        )
                    """)
                    db.execute("""
                        CREATE INDEX IF NOT EXISTS idx_standalone_quota_creator
                        ON standalone_quota_usage(creator_id,status,enqueued_at)
                    """)
                    reserved = db.execute("""
                        SELECT COUNT(*) FROM standalone_quota_usage
                        WHERE creator_id=? AND status='running'
                    """, (cid,)).fetchone()[0]
                    if quota < reserved:
                        raise ValueError(f"Quota cannot be lower than {reserved} currently reserved videos.")
                db.execute("""
                    UPDATE creators
                    SET quota_limit=?,production_authorized=1,
                        quota_reset_at=CASE WHEN ? IS NULL
                                            THEN quota_reset_at
                                            ELSE ? END
                    WHERE creator_id=?
                """, (quota,quota,time.time(),cid))
                admin_audit(db, "creator_quota_changed", f"{cid}: {quota if quota is not None else 'unlimited'}")
            await notify_creator(
                context, cid,
                "Your video quota has been set to " + (str(quota) if quota is not None else "Unlimited") + "."
            )
            await query.answer("Quota updated.")
            await query.edit_message_text(f"{cid} quota set to {quota if quota is not None else 'Unlimited'}.")
            return

        if data.startswith("mb:approve:"):
            aid = data.split(":", 2)[2]
            if not aid.isdigit():
                raise ValueError("Invalid request ID.")
            buttons = [[InlineKeyboardButton(f"{n} video(s)", callback_data=f"mb:yes:{aid}:{n}")] for n in range(1, 11)]
            await query.answer()
            await query.edit_message_text(f"Choose quota for request #{aid}:", reply_markup=InlineKeyboardMarkup(buttons))
            return

        if data.startswith("mb:yes:"):
            _, _, aid, videos = data.split(":", 3)
            if not aid.isdigit() or not videos.isdigit() or not 1 <= int(videos) <= 10:
                raise ValueError("Invalid approval selection.")
            with sqlite3.connect(CONTROL_DB) as db:
                db.row_factory = sqlite3.Row
                req = db.execute("""
                    SELECT creator_id FROM approvals WHERE approval_id=?
                    AND status='pending' AND action='production_access'
                """, (int(aid),)).fetchone()
                if not req:
                    raise ValueError("Request is no longer pending.")
                cid = req["creator_id"]
                creator = db.execute("SELECT enabled FROM creators WHERE creator_id=?", (cid,)).fetchone()
                if not creator or not creator["enabled"]:
                    raise ValueError("Creator is missing or disabled.")
                db.execute("""
                    UPDATE approvals SET status='approved',decided_by=?,decision_at=?
                    WHERE approval_id=? AND status='pending'
                """, (f"telegram:{OWNER_ID}", int(__import__("time").time()), int(aid)))
                db.execute("""
                    UPDATE creators
                    SET access_policy='approval',production_authorized=1,
                        quota_limit=?,quota_reset_at=?
                    WHERE creator_id=?
                """, (int(videos),time.time(),cid))
                db.execute("""
                    INSERT INTO quota_grants(creator_id,videos,granted_by,granted_at,approval_id)
                    VALUES(?,?,?,?,?)
                """, (cid, int(videos), f"telegram:{OWNER_ID}",
                      int(__import__("time").time()), int(aid)))
                admin_audit(db, "production_access_approved", f"{cid}: {videos}; request={aid}")
            await notify_creator(context, cid, f"Your production access request has been approved. Your video quota is {videos}.")
            await query.answer("Approved.")
            await query.edit_message_text(f"Approved {cid} for {videos} video(s).")
            return

        if data.startswith("mb:deny:"):
            aid = data.split(":", 2)[2]
            if not aid.isdigit():
                raise ValueError("Invalid request ID.")
            with sqlite3.connect(CONTROL_DB) as db:
                req = db.execute("""
                    SELECT creator_id FROM approvals WHERE approval_id=?
                    AND status='pending' AND action='production_access'
                """, (int(aid),)).fetchone()
                if not req:
                    raise ValueError("Request is no longer pending.")
                cid = req[0]
                cur = db.execute("""
                    UPDATE approvals SET status='denied',decided_by=?,decision_at=?
                    WHERE approval_id=? AND status='pending' AND action='production_access'
                """, (f"telegram:{OWNER_ID}", int(__import__("time").time()), int(aid)))
                if cur.rowcount != 1:
                    raise ValueError("Request is no longer pending.")
                admin_audit(db, "production_access_denied", f"{cid}; request={aid}")
            await notify_creator(context, cid, "Your production access request was not approved by Admin. You can contact Admin if you need clarification.")
            await query.answer("Denied.")
            await query.edit_message_text(f"Request #{aid} denied. History retained.")
            return

        await query.answer("Unknown action.", show_alert=True)

    except Exception as exc:
        await query.answer(str(exc)[:180], show_alert=True)






def _record_admin_bot_health(**values):
    multibot_root = str(pathlib.Path.home() / "Mythveil" / "multibot")
    if multibot_root not in sys.path:
        sys.path.insert(0, multibot_root)
    from bridge import record_bot_health
    record_bot_health("admin", **values)


async def admin_update_health(update, context):
    update_type = "callback" if update.callback_query else "message" if update.message else "other"
    try:
        await asyncio.to_thread(
            _record_admin_bot_health,
            last_update_at=time.time(), last_update_type=update_type,
        )
    except Exception as exc:
        print("Admin update-health write failed:", type(exc).__name__, flush=True)


async def admin_runtime_health_loop(application):
    """Prove Admin event-loop progress and independently probe Telegram API."""
    last_probe = 0.0
    while True:
        now = time.time()
        try:
            updater = getattr(application, "updater", None)
            await asyncio.to_thread(
                _record_admin_bot_health,
                event_loop_heartbeat_at=now,
                updater_running=bool(updater and updater.running),
            )
        except Exception as exc:
            print("Admin event-loop health write failed:", type(exc).__name__, flush=True)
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
                    _record_admin_bot_health,
                    telegram_probe_at=last_probe,
                    telegram_probe_ok=probe_ok,
                    telegram_probe_error=probe_error,
                )
            except Exception as exc:
                print("Admin Telegram probe-health write failed:", type(exc).__name__, flush=True)
        await asyncio.sleep(15)


async def admin_post_init(application):
    from telegram import BotCommand
    registration_init_db()
    await application.bot.set_my_commands([
        BotCommand("start", "Open Admin controls"),
        BotCommand("help", "Show supported commands"),
        BotCommand("status", "Show system status"),
        BotCommand("project", "Show project information"),
        BotCommand("logs", "Show recent logs"),
        BotCommand("adminlogs", "Show Admin logs"),
        BotCommand("files", "List project files"),
        BotCommand("getfile", "Retrieve a project file"),
        BotCommand("addcreator", "Register a Creator"),
        BotCommand("cancel", "Cancel Creator registration"),
        BotCommand("creators", "List registered Creators"),
        BotCommand("requests", "Show pending access requests"),
        BotCommand("askcreator2jobs", "Ask Creator 2 about saved jobs"),
        BotCommand("jarvis", "Jarvis reports, incidents and recovery"),
    ])
    application.bot_data["_admin_runtime_health_task"] = asyncio.create_task(
        admin_runtime_health_loop(application)
    )
    # JarvisService owns the recovery/notification lifecycle. Admin only
    # exposes its Telegram client and command handlers; it must not start a
    # second monitoring loop from post_init.


async def admin_post_shutdown(application):
    tasks = []
    for key in ("_admin_runtime_health_task", "_admin_notification_task"):
        task = application.bot_data.pop(key, None)
        if task:
            task.cancel()
            tasks.append(task)
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    await asyncio.to_thread(stop_registration_tunnel)



_ADMIN_ERROR_LAST = {}
_ADMIN_ERROR_SUPPRESSED = {}
_ADMIN_ERROR_LOCK = threading.Lock()


async def admin_application_error(update, context):
    """Rate-limit repeated Telegram transport errors while preserving diagnostics."""
    error = context.error
    name = type(error).__name__ if error else "UnknownError"
    detail = str(error)[:240] if error else "No exception detail"
    if name in {"NetworkError", "TimedOut", "ConnectTimeout", "ReadTimeout"}:
        key = (name, detail)
        now = time.monotonic()
        with _ADMIN_ERROR_LOCK:
            previous = _ADMIN_ERROR_LAST.get(key, 0.0)
            if now - previous < 60:
                _ADMIN_ERROR_SUPPRESSED[key] = _ADMIN_ERROR_SUPPRESSED.get(key, 0) + 1
                return
            suppressed = _ADMIN_ERROR_SUPPRESSED.pop(key, 0)
            _ADMIN_ERROR_LAST[key] = now
        suffix = ("; suppressed_repeats=" + str(suppressed)) if suppressed else ""
        print("ADMIN TELEGRAM NETWORK WARNING:", name, detail + suffix, flush=True)
        return
    print("ADMIN HANDLER ERROR:", name, detail, flush=True)



def build_application(token=None):
    try:
        subprocess.run(
            [sys.executable, str(CONTROL_SCRIPT), "init"],
            check=True, capture_output=True, text=True, timeout=30
        )
    except subprocess.CalledProcessError as exc:
        print("ADMIN CONTROL DATABASE INITIALIZATION FAILED", flush=True)
        if exc.stdout:
            print("ADMIN CONTROL INIT STDOUT:\n" + str(exc.stdout)[-6000:], flush=True)
        if exc.stderr:
            print("ADMIN CONTROL INIT STDERR:\n" + str(exc.stderr)[-6000:], flush=True)
        raise
    except Exception as exc:
        print("ADMIN CONTROL DATABASE INITIALIZATION FAILED: "
              + type(exc).__name__ + ": " + str(exc)[:500], flush=True)
        raise
    token = str(token or TOKEN_FILE.read_text().strip())
    app = (
        ApplicationBuilder()
        .token(token)
        .connect_timeout(15)
        .read_timeout(30)
        .write_timeout(30)
        .pool_timeout(15)
        .get_updates_connect_timeout(15)
        .get_updates_read_timeout(45)
        .get_updates_write_timeout(30)
        .get_updates_pool_timeout(15)
        .post_init(admin_post_init)
        # JarvisOperationsService stops its monitor before the Telegram host shuts down.
        .post_stop(admin_post_shutdown)
        .build()
    )
    app.add_handler(TypeHandler(Update, admin_update_health), group=-2)
    app.add_error_handler(admin_application_error)
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("status", status))
    app.add_handler(CommandHandler("project", project))
    app.add_handler(CommandHandler("logs", logs))
    app.add_handler(CommandHandler("adminlogs", adminlogs))
    app.add_handler(CommandHandler("files", list_files))
    app.add_handler(CommandHandler("getfile", get_file))
    app.add_handler(CommandHandler("addcreator", addcreator_command))
    app.add_handler(CommandHandler("cancel", cancel_addcreator))
    app.add_handler(CommandHandler("creators", creators_command))
    app.add_handler(CommandHandler("requests", requests_command))
    app.add_handler(CommandHandler("askcreator2jobs", ask_creator2_jobs_command))
    sys.path.insert(0, str(pathlib.Path.home() / "Mythveil"))
    from multibot import jarvis_telegram as jarvis_telegram_module
    jarvis_telegram_module.register_admin_handlers(app, background_handler)

    app.add_handler(MessageHandler(filters.Regex(re.compile(r"(?i)^help$")), help_command))
    app.add_handler(MessageHandler(filters.Document.ALL, receive_update))
    app.add_handler(CallbackQueryHandler(background_handler(registration_callback, "registration_callback"), pattern=r"^reg:"))
    app.add_handler(CallbackQueryHandler(background_handler(multibot_callback, "multibot_callback"), pattern=r"^(mb:|jrv:(ack|apply|verify|owner-resolve|resume|resume-confirm|resume-cancel):)"))
    app.add_handler(CallbackQueryHandler(background_handler(approve_update, "approve_update"), pattern=r"^upd:(yes|no)$"))
    return app


def main():
    app = build_application()
    print("The Hidden Why Admin starting...")
    app.run_polling(poll_interval=2, timeout=30, bootstrap_retries=-1)

if __name__ == "__main__":
    main()
