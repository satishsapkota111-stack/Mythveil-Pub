#!/usr/bin/env python3
"""Registry-driven Creator Bot manager. Admin Bot is never managed here."""
import argparse
import fcntl
import hashlib
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time
import json
import shutil
from pathlib import Path

ROOT = Path.home() / "Mythveil"
DB = ROOT / "multibot" / "control.db"
BOT_HEALTH_DIR = Path.home() / ".cache" / "mythveil" / "bot-health"
BOT_SCRIPT = ROOT / "creator" / "bot.py"
CHECK_INTERVAL = 10
RESTART_DELAY = 5
STOP_TIMEOUT = 10
ROTATION_SLEEP_SECONDS = 20
SUPERVISOR_ROTATION_GRACE_SECONDS = 120

def _proc_start_time(pid):
    try:
        raw = (Path("/proc") / str(pid) / "stat").read_text(encoding="utf-8")
        close = raw.rfind(")")
        fields = raw[close + 2:].split()
        return fields[19] if len(fields) > 19 else None
    except (OSError, IndexError):
        return None

def _is_creator_script(pid):
    try:
        args = (Path("/proc") / str(pid) / "cmdline").read_bytes().split(b"\\0")
        return any(str(BOT_SCRIPT).encode() in arg for arg in args if arg)
    except OSError:
        return False

class AdoptedProcess:
    """Popen-compatible monitor for one verified orphaned Creator process.

Adopted PIDs retain their original process group so drain/stop remains scoped.
"""
    def __init__(self, pid):
        self.pid = int(pid)
        self._start_time = _proc_start_time(self.pid)
        self.returncode = None
        if self._start_time is None or not _is_creator_script(self.pid):
            raise RuntimeError("Creator PID identity changed during adoption.")
        if os.getpgid(self.pid) != self.pid:
            raise RuntimeError("Orphaned Creator is not its own process-group leader; refusing adoption.")

    def poll(self):
        if self.returncode is not None:
            return self.returncode
        if (_proc_start_time(self.pid) != self._start_time
                or not _is_creator_script(self.pid)):
            self.returncode = 0
        return self.returncode

    def wait(self, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout
        while self.poll() is None:
            if deadline is not None and time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(str(self.pid), timeout)
            time.sleep(0.1)
        return self.returncode


def connect():
    db = sqlite3.connect(str(DB), timeout=10)
    db.row_factory = sqlite3.Row
    return db

def registry():
    with connect() as db:
        row = db.execute(
            "SELECT mode FROM system_state WHERE id=1"
        ).fetchone()
        mode = row["mode"] if row else "unknown"
        rows = db.execute("""
            SELECT c.creator_id,c.display_name,c.bot_token_file,
                   c.telegram_bot_id,c.enabled,c.access_policy,
                   c.production_authorized,
                   COALESCE(b.enabled,1) AS runtime_enabled
            FROM creators c
            LEFT JOIN bot_runtime b
              ON b.bot_key='creator:' || c.creator_id
            ORDER BY c.created_at,c.creator_id
        """).fetchall()
    return mode, [dict(r) for r in rows]

def base_for(cid):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid or ""):
        raise ValueError("Invalid creator ID.")
    if cid == "mythveil_creator":
        return ROOT / "creator"
    return ROOT / "creators" / cid

def desired():
    mode, rows = registry()
    result, errors, seen_ids = {}, {}, {}

    if mode != "normal":
        return mode, result, errors

    for row in rows:
        cid = row["creator_id"]

        if not row["enabled"] or not row["runtime_enabled"]:
            continue
        # Bot lifecycle is controlled only by creators.enabled and bot_runtime.enabled.
        # Production access policy is enforced by the Creator Bot/bridge, not process startup.
        # Approval-pending and production-disabled bots remain online for Admin requests.
        # Approval-pending creators may start in request-only mode.
        # Creator Bot independently blocks all production until Admin authorization.

        bot_id = str(row.get("telegram_bot_id") or "")
        if bot_id and bot_id in seen_ids:
            errors[cid] = "Duplicate Telegram bot ID registered to " + seen_ids[bot_id]
            continue
        if bot_id:
            seen_ids[bot_id] = cid

        token = Path(row.get("bot_token_file") or "").expanduser()
        if not token.is_absolute():
            token = ROOT / token
        token = token.resolve()

        if not token.is_file() or not token.stat().st_size:
            errors[cid] = "Token file missing or empty."
            continue

        try:
            base = base_for(cid).resolve()
        except Exception as exc:
            errors[cid] = str(exc)
            continue

        result[cid] = {
            "creator_id": cid,
            "display_name": row["display_name"],
            "token": str(token),
            "base": str(base),
        }

    return mode, result, errors

def runtime_update(cid, **values):
    allowed = {"last_seen", "last_start", "last_exit", "last_error"}
    values = {k: v for k, v in values.items() if k in allowed}
    if not values:
        return

    with connect() as db:
        db.execute("""
            INSERT OR IGNORE INTO bot_runtime(bot_key,enabled)
            VALUES(?,1)
        """, ("creator:" + cid,))
        fields = ",".join(k + "=?" for k in values)
        db.execute(
            "UPDATE bot_runtime SET " + fields + " WHERE bot_key=?",
            (*values.values(), "creator:" + cid)
        )

def classify_bot_health(record, now, last_start=None):
    """Classify Telegram responsiveness without treating inactivity as failure."""
    if not isinstance(record, dict):
        return "unknown"
    try:
        heartbeat = float(record.get("event_loop_heartbeat_at") or 0)
        current = float(now)
    except (TypeError, ValueError):
        return "unknown"
    if heartbeat <= 0 or heartbeat > current + 30:
        return "unknown"
    if current - heartbeat > 120:
        return "event_loop_stalled"
    updater_running = record.get("updater_running")
    if updater_running in (0, False, "0") and last_start:
        try:
            if current - float(last_start) >= 90:
                return "polling_stopped"
        except (TypeError, ValueError):
            pass
    probe_at = record.get("telegram_probe_at")
    if probe_at is None:
        if last_start:
            try:
                if current - float(last_start) >= 120:
                    return "telegram_probe_stale"
            except (TypeError, ValueError):
                pass
        return "starting"
    try:
        probe_age = current - float(probe_at)
    except (TypeError, ValueError):
        return "telegram_probe_stale"
    if probe_age < -30 or probe_age > 180:
        return "telegram_probe_stale"
    if record.get("telegram_probe_ok") not in (1, True, "1"):
        return "telegram_api_unreachable"
    return "healthy"


def bot_responsiveness_state(cid, now=None):
    """Read the atomic local heartbeat; missing telemetry never triggers a restart."""
    current = float(time.time() if now is None else now)
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", str(cid or "")):
        return "unknown"
    health_path = BOT_HEALTH_DIR / ("creator-" + str(cid) + ".json")
    try:
        if health_path.is_symlink() or not health_path.is_file():
            return "unknown"
        record = json.loads(health_path.read_text(encoding="utf-8"))
        if not isinstance(record, dict) or record.get("bot_key") != "creator:" + str(cid):
            return "unknown"
        with connect() as db:
            runtime = db.execute(
                "SELECT last_start FROM bot_runtime WHERE bot_key=?",
                ("creator:" + str(cid),),
            ).fetchone()
        return classify_bot_health(
            record, current, runtime["last_start"] if runtime else None,
        )
    except (OSError, json.JSONDecodeError, sqlite3.Error, TypeError, ValueError):
        return "unknown"


def set_supervisor_rotation_window(active=True):
    """Publish the intentional four-hour Supervisor restart window for Jarvis."""
    with connect() as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS jarvis_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL)"
        )
        if active:
            expires = int(time.time()) + SUPERVISOR_ROTATION_GRACE_SECONDS
            db.execute(
                "INSERT INTO jarvis_meta(key,value) VALUES('supervisor_rotation_until',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(expires),),
            )
        else:
            db.execute("DELETE FROM jarvis_meta WHERE key='supervisor_rotation_until'")


def stop_child(cid, proc, reason):
    if proc.poll() is None:
        print("STOP:", cid, reason, flush=True)
        # Every Creator child has its own session/process group.
        # Stop only this creator and any subprocesses it started.
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

        try:
            proc.wait(timeout=STOP_TIMEOUT)
        except subprocess.TimeoutExpired:
            print("STOP TIMEOUT:", cid, "sending SIGKILL", flush=True)
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()

        # Allow remaining descendants a short graceful-exit window.
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            try:
                os.killpg(proc.pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.2)

        # Reap any descendant that ignored SIGTERM.
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

    runtime_update(cid, last_exit=int(time.time()), last_error=reason)

def launch(spec):
    cid = spec["creator_id"]
    base = Path(spec["base"])
    (base / "inbox").mkdir(parents=True, exist_ok=True)

    env = os.environ.copy()
    env["MYTHVEIL_CREATOR_ID"] = cid
    env["MYTHVEIL_BASE"] = str(base)
    env["MYTHVEIL_BOT_TOKEN_FILE"] = spec["token"]
    env["PYTHONUNBUFFERED"] = "1"

    logs = ROOT / "logs" / "creators"
    logs.mkdir(parents=True, exist_ok=True)
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", cid)
    log = open(logs / (safe + ".log"), "a", encoding="utf-8")
    log.write("\n=== Creator start " + time.strftime("%Y-%m-%d %H:%M:%S") + " ===\n")
    log.flush()

    proc = subprocess.Popen(
        [sys.executable, str(BOT_SCRIPT)],
        cwd=str(base),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    log.close()

    now = int(time.time())
    runtime_update(cid, last_start=now, last_seen=now, last_error=None)
    print("START:", cid, "PID:", proc.pid, flush=True)
    return proc

def dry_run():
    mode, bots, errors = desired()
    print("MODE:", mode.upper())
    print("ELIGIBLE CREATOR BOTS:")
    for cid, spec in bots.items():
        print("-", cid, "|", spec["display_name"], "| token verified |", spec["base"])
    if not bots:
        print("- None")
    for cid, error in errors.items():
        print("BLOCKED:", cid, "|", error)
    print("Admin Bot is excluded.")
    print("DRY RUN ONLY: no process started or stopped.")

_SUPERVISOR_LOCK = None

def acquire_supervisor_lock():
    """Refuse a second Supervisor instance; lock remains held for process lifetime."""
    global _SUPERVISOR_LOCK
    lock_path = ROOT / "multibot" / ".supervisor-runtime.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise RuntimeError("Another Creator Supervisor holds the singleton lock.")
    handle.seek(0)
    handle.truncate()
    handle.write(str(os.getpid()))
    handle.flush()
    _SUPERVISOR_LOCK = handle

def unmanaged_creator_process(cid, base):
    """Find managed-identity or legacy root-launched Creator processes."""
    proc_root = Path("/proc")
    expected_base = str(Path(base).resolve())
    project_root = str(ROOT.resolve())
    for entry in proc_root.iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            args = (entry / "cmdline").read_bytes().split(b"\0")
            cmd = " ".join(x.decode("utf-8", "replace") for x in args if x)
            if str(BOT_SCRIPT) not in cmd:
                continue
            creator_id = ""
            token_path = ""
            try:
                for item in (entry / "environ").read_bytes().split(b"\0"):
                    if item.startswith(b"MYTHVEIL_CREATOR_ID="):
                        creator_id = item.split(b"=", 1)[1].decode("utf-8", "replace")
                    elif item.startswith(b"MYTHVEIL_BOT_TOKEN_FILE="):
                        token_path = item.split(b"=", 1)[1].decode("utf-8", "replace")
            except OSError:
                pass
            cwd = str((entry / "cwd").resolve())
            if creator_id == cid:
                return int(entry.name)
            if not creator_id and token_path:
                candidate = Path(token_path).expanduser()
                if not candidate.is_absolute():
                    candidate = ROOT / candidate
                with connect() as db:
                    row = db.execute(
                        "SELECT bot_token_file FROM creators WHERE creator_id=?", (cid,)
                    ).fetchone()
                registered = Path(row[0]).expanduser() if row and row[0] else Path("/")
                if not registered.is_absolute():
                    registered = ROOT / registered
                if candidate.resolve(strict=False) == registered.resolve(strict=False):
                    return int(entry.name)
            if not creator_id and not token_path and cwd in {expected_base, project_root}:
                return int(entry.name)
        except (OSError, PermissionError, ProcessLookupError, sqlite3.Error):
            continue
    return None

def creator_process_group_alive(pgid):
    """Return whether a Creator's isolated process group still has live descendants."""
    try:
        os.killpg(int(pgid), 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        # Inability to inspect is not proof that the group is gone.
        return True


def _work_lease_is_active(work_heartbeat, updated_at, now, stale_after=1800):
    """Use updated_at as a bounded fallback for legacy active rows without heartbeats."""
    timestamp = work_heartbeat if work_heartbeat is not None else updated_at
    if timestamp is None:
        # Missing both timestamps is not proof that work has ended.
        return True
    try:
        return float(timestamp) >= float(now) - float(stale_after)
    except (TypeError, ValueError):
        # Malformed lease metadata is ambiguous; fail closed.
        return True


def creator_has_active_work(cid):
    """Drain only while at least one tracked Creator work lease is fresh."""
    try:
        with connect() as db:
            now = time.time()
            rows = db.execute("""
                SELECT work_heartbeat,updated_at FROM standalone_quota_usage
                WHERE creator_id=? AND work_active=1
            """, (cid,)).fetchall()
        return any(
            _work_lease_is_active(row[0], row[1], now)
            for row in rows
        )
    except sqlite3.Error as exc:
        # Fail closed: if work state cannot be read, do not stop a running bot.
        print("DRAIN CHECK ERROR:", cid, str(exc)[:180], flush=True)
        return True


def pending_deletions():
    with connect() as db:
        rows = db.execute("""
            SELECT d.deletion_id,d.creator_id,d.status,c.bot_token_file
            FROM creator_deletion_requests d
            LEFT JOIN creators c ON c.creator_id=d.creator_id
            WHERE d.status IN ('pending','draining','blocked')
            ORDER BY d.deletion_id
        """).fetchall()
    return [dict(row) for row in rows]

def set_deletion_state(deletion_id, status, error=None):
    with connect() as db:
        db.execute("""
            UPDATE creator_deletion_requests
            SET status=?,last_error=?,completed_at=CASE WHEN ?='complete' THEN ? ELSE completed_at END
            WHERE deletion_id=?
        """, (status, str(error)[:500] if error else None,
              status, int(time.time()), deletion_id))

def complete_creator_deletion(request):
    """Delete verified creator-owned files and records after process/work are gone."""
    cid = request["creator_id"]
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid or ""):
        raise ValueError("Invalid creator ID.")
    with connect() as db:
        row = db.execute("SELECT bot_token_file FROM creators WHERE creator_id=?", (cid,)).fetchone()
        if not row:
            set_deletion_state(request["deletion_id"], "complete")
            return "Creator registry entry was already absent."
        running = db.execute("""
            SELECT COUNT(*) FROM standalone_quota_usage
            WHERE creator_id=? AND work_active=1
        """, (cid,)).fetchone()[0]
        if running:
            raise RuntimeError("Tracked production work is still running.")

    token_value = row["bot_token_file"]
    if not token_value:
        raise ValueError("No token-file path is registered; refusing partial deletion.")
    token_raw = Path(token_value).expanduser()
    if not token_raw.is_absolute():
        token_raw = ROOT / token_raw
    if token_raw.is_symlink() or token_raw.parent.is_symlink():
        raise ValueError("Registered token path or parent is a symlink.")
    token = token_raw.resolve(strict=False)

    secrets_path = ROOT / "secrets"
    if secrets_path.is_symlink():
        raise ValueError("Mythveil secrets directory is a symlink.")
    secrets_root = secrets_path.resolve()
    if cid == "mythveil_creator":
        allowed_token = secrets_root / "telegram_bot_token.txt"
        data_dir = None
    else:
        expected_data = ROOT / "creators" / cid
        if expected_data.is_symlink():
            raise ValueError("Creator data directory is a symlink.")
        if expected_data.resolve(strict=False).parent != (ROOT / "creators").resolve():
            raise ValueError("Creator data directory escaped its dedicated root.")
        data_dir = expected_data
        allowed_token = data_dir.resolve() / "bot_token.txt"
        if token.parent == secrets_root and cid.casefold() in token.name.casefold():
            allowed_token = token

    if token != allowed_token.resolve(strict=False):
        raise ValueError("Registered token path is not in the verified creator-owned location: " + str(token))
    if token.is_symlink():
        raise ValueError("Token file is a symlink.")

    engine_root = str(ROOT / "engine")
    if engine_root not in sys.path:
        sys.path.insert(0, engine_root)
    from config.credentials import SECRETS
    secrets = Path(SECRETS)
    if secrets.is_symlink():
        raise ValueError("Shared secrets root is a symlink; refusing deletion.")
    oauth_root = secrets.resolve() / "youtube"
    oauth_dir = oauth_root / cid
    if oauth_root.exists() and oauth_root.is_symlink():
        raise ValueError("YouTube credential root is a symlink.")
    if oauth_dir.exists():
        if oauth_dir.is_symlink() or oauth_dir.resolve(strict=False).parent != oauth_root.resolve():
            raise ValueError("Creator YouTube credential directory failed ownership validation.")

    jobs_root = ROOT / "engine" / "jobs"
    owned_jobs = []
    if jobs_root.is_dir() and not jobs_root.is_symlink():
        for folder in jobs_root.iterdir():
            manifest = folder / "job.json"
            if not folder.is_dir() or folder.is_symlink() or not manifest.is_file() or manifest.is_symlink():
                continue
            try:
                job = json.loads(manifest.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if job.get("creator_id") == cid:
                if folder.resolve(strict=False).parent != jobs_root.resolve():
                    raise ValueError("Owned job folder escaped engine/jobs.")
                owned_jobs.append(folder)

    if data_dir is not None and data_dir.exists():
        if data_dir.is_symlink() or data_dir.resolve(strict=False).parent != (ROOT / "creators").resolve():
            raise ValueError("Creator data directory failed ownership validation.")

    default_files, default_dirs = [], []
    if cid == "mythveil_creator":
        inbox = ROOT / "creator" / "inbox"
        if inbox.is_symlink() or not inbox.is_dir():
            raise ValueError("Default creator inbox is missing or unsafe.")
        creator_hash = hashlib.sha256(cid.encode("utf-8")).hexdigest()[:12]
        known = {
            "approved_topics.json", "held_topics.json", "production_history.json",
            "production_queue.json", "production_requests.json", "provider_rotation.json",
            "story_state.json", "trend_candidates.json", "video_generation_queue.json",
        }
        for item in inbox.iterdir():
            owned = (
                item.name in known
                or item.name in {"topic_history_" + creator_hash + ".json",
                                 "trend_candidates_" + creator_hash + ".json"}
                or re.match(r"^\d{8}_\d{6}_\d+_", item.name) is not None
            )
            if owned:
                if item.is_symlink():
                    raise ValueError("Default creator data item is a symlink: " + item.name)
                if item.is_file():
                    default_files.append(item)
                elif item.is_dir():
                    raise ValueError("Unexpected directory among default creator inbox data: " + item.name)
        drafts = ROOT / "creator" / "drafts"
        if drafts.exists():
            if drafts.is_symlink() or drafts.resolve(strict=False).parent != (ROOT / "creator").resolve():
                raise ValueError("Default creator drafts directory failed ownership validation.")
            default_dirs.append(drafts)
        for dirname in ("diagnostics", "script_drafts"):
            folder = inbox / dirname
            if folder.exists():
                if folder.is_symlink() or folder.resolve(strict=False).parent != inbox.resolve():
                    raise ValueError("Default creator data directory failed ownership validation: " + dirname)
                default_dirs.append(folder)

    creator_log = ROOT / "logs" / "creators" / (re.sub(r"[^A-Za-z0-9_-]", "_", cid) + ".log")
    if creator_log.exists() and creator_log.is_symlink():
        raise ValueError("Creator log path is a symlink.")

    if token.exists():
        token.unlink()
    if oauth_dir.exists():
        shutil.rmtree(oauth_dir)
    if data_dir is not None and data_dir.exists():
        shutil.rmtree(data_dir)
    for folder in owned_jobs:
        shutil.rmtree(folder)
    for item in default_files:
        item.unlink()
    for folder in default_dirs:
        shutil.rmtree(folder)
    if creator_log.exists():
        creator_log.unlink()

    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        incident_ids = []
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='support_incidents'").fetchone():
            incident_ids = [r[0] for r in db.execute("SELECT incident_id FROM support_incidents WHERE creator_id=?", (cid,))]
        approval_ids = [r[0] for r in db.execute("SELECT approval_id FROM approvals WHERE creator_id=?", (cid,))]
        if incident_ids:
            marks = ",".join("?" for _ in incident_ids)
            for table in ("support_admin_notifications", "support_creator_notifications"):
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    db.execute(f"DELETE FROM {table} WHERE incident_id IN ({marks})", incident_ids)
        if approval_ids and db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='admin_notifications'").fetchone():
            marks = ",".join("?" for _ in approval_ids)
            db.execute(f"DELETE FROM admin_notifications WHERE approval_id IN ({marks})", approval_ids)
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")]
        for table in tables:
            if table in {"creators", "audit", "creator_deletion_requests", "bot_runtime"}:
                continue
            columns = {r[1] for r in db.execute(f'PRAGMA table_info("{table}")')}
            if "creator_id" in columns:
                db.execute(f'DELETE FROM "{table}" WHERE creator_id=?', (cid,))
        db.execute("DELETE FROM bot_runtime WHERE bot_key=?", ("creator:" + cid,))
        db.execute("DELETE FROM creators WHERE creator_id=?", (cid,))
        db.execute(
            "INSERT INTO audit(actor,event,details,created_at) VALUES(?,?,?,?)",
            ("admin", "creator_permanently_deleted",
             f"{cid}; jobs={len(owned_jobs)}; private_files={len(default_files)}",
             int(time.time()))
        )
        db.execute("""
            UPDATE creator_deletion_requests
            SET status='complete',last_error=NULL,completed_at=?
            WHERE deletion_id=?
        """, (int(time.time()), request["deletion_id"]))
    return f"Deleted {cid}; removed {len(owned_jobs)} owned jobs and {len(default_files)} private inbox files."

def creator_code_fingerprint():
    """Fingerprint tracked executable source and explicit static JSON contracts."""
    digest = hashlib.sha256()
    tracked = subprocess.run(
        ["git", "ls-files", "-z", "--", "creator", "engine", "config",
         "multibot/bridge.py", "multibot/control.py"],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        check=False,
    )
    if tracked.returncode:
        # Isolated validation snapshots are extracted from a Git archive and
        # intentionally contain no .git directory. In that case, enumerate only
        # the same approved source roots; the exclusions below keep runtime data
        # and inert inbox uploads out of the reload fingerprint.
        tracked_names = []
        excluded_walk = {
            "__pycache__", "jobs", "trash", "previews", "creator_generated",
            "runtime", "data", "logs", "backups", "models", "audio", "videos",
            "storage", "state", ".git",
        }
        for dirname in ("creator", "engine", "config"):
            base = ROOT / dirname
            if not base.is_dir() or base.is_symlink():
                continue
            for current, dirs, names in os.walk(base, followlinks=False):
                here = Path(current)
                dirs[:] = sorted(
                    name for name in dirs
                    if name not in excluded_walk and not (here / name).is_symlink()
                )
                for name in sorted(names):
                    candidate = here / name
                    if candidate.is_symlink():
                        continue
                    if candidate.suffix == ".py" or candidate.relative_to(ROOT).as_posix() in {
                        "config/niche_catalog.json",
                        "engine/config/voice_roles.json",
                        "engine/config/voice_rotation.json",
                        "engine/config/voices.json",
                        "engine/config/niches/default.json",
                        "engine/pipeline/example_script.json",
                    }:
                        tracked_names.append(candidate.relative_to(ROOT).as_posix())
        for relative in ("multibot/bridge.py", "multibot/control.py"):
            candidate = ROOT / relative
            if candidate.is_file() and not candidate.is_symlink():
                tracked_names.append(relative)
    else:
        tracked_names = [
            raw.decode("utf-8", "replace")
            for raw in tracked.stdout.split(b"\0") if raw
        ]
    files = []
    excluded_dirs = {
        "__pycache__", "jobs", "trash", "previews", "creator_generated",
        "runtime", "data", "logs", "backups", "models", "audio", "videos",
        "storage", "state",
    }
    static_json = {
        "config/niche_catalog.json",
        "engine/config/voice_roles.json",
        "engine/config/voice_rotation.json",
        "engine/config/voices.json",
        "engine/config/niches/default.json",
        "engine/pipeline/example_script.json",
    }
    for relative in tracked_names:
        path = ROOT / relative
        parts = Path(relative).parts
        if relative in static_json:
            pass
        elif relative in {"multibot/bridge.py", "multibot/control.py"}:
            pass
        elif len(parts) >= 1 and parts[0] in {"creator", "engine", "config"}:
            if path.suffix != ".py" or any(part in excluded_dirs for part in parts):
                continue
            # Creator inbox accepts uploaded Python files as inert documents.
            if parts[:2] == ("creator", "inbox") and path.name != "trends_engine.py":
                continue
        else:
            continue
        if path.is_file() and not path.is_symlink():
            files.append((relative, path))

    for relative, path in sorted(files):
        try:
            body = path.read_bytes()
        except OSError as exc:
            raise RuntimeError("Cannot fingerprint Creator source file " + relative) from exc
        digest.update(relative.encode("utf-8"))
        digest.update(b"\0")
        digest.update(body)
        digest.update(b"\0")
    return digest.hexdigest()

def lifecycle_error_policy(error):
    """Choose whether a registry/configuration error justifies stopping a live child."""
    message = str(error or "").strip()
    if message.startswith("Duplicate Telegram bot ID registered to "):
        return "isolate_conflicting_creator"
    if message in {"Token file missing or empty."}:
        return "preserve_existing_child"
    # Unknown or transient registry faults must not kill a currently healthy bot.
    return "preserve_existing_child"


def run():
    try:
        acquire_supervisor_lock()
    except Exception as exc:
        print("SUPERVISOR START BLOCKED:", str(exc), flush=True)
        return
    # A successfully acquired singleton lock proves a new Supervisor instance
    # is live; retire any marker left by its predecessor's planned rotation.
    set_supervisor_rotation_window(False)
    children = {}
    child_fingerprints = {}
    restart_at = {}
    active_fingerprint = creator_code_fingerprint()
    fingerprint_candidate = None
    fingerprint_candidate_since = 0.0
    reload_notice_pending = False
    stopping = False
    rotation_requested = False

    def request_stop(signum, frame):
        nonlocal rotation_requested
        rotation_requested = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    print("Creator Supervisor active. Admin Bot excluded.", flush=True)

    try:
        while not stopping:
            try:
                if rotation_requested:
                    # Refresh while draining; a long-running production job may
                    # legitimately extend the gap before runit starts us again.
                    set_supervisor_rotation_window(True)
                mode, wanted, errors = desired()
                now = int(time.time())
                current_fingerprint = creator_code_fingerprint()
                # Source syncs may update several files over multiple polling cycles.
                # Debounce the fingerprint so transient intermediate trees do not
                # repeatedly trigger drain/reload messages or interrupt active work.
                if current_fingerprint == active_fingerprint:
                    fingerprint_candidate = None
                    fingerprint_candidate_since = 0.0
                elif fingerprint_candidate != current_fingerprint:
                    fingerprint_candidate = current_fingerprint
                    fingerprint_candidate_since = time.monotonic()
                elif time.monotonic() - fingerprint_candidate_since >= 20:
                    if not reload_notice_pending:
                        print("CREATOR SOURCE UPDATE DETECTED; draining active work before reload.",
                              flush=True)
                        reload_notice_pending = True
                    active_fingerprint = current_fingerprint
                    fingerprint_candidate = None
                    fingerprint_candidate_since = 0.0

                effective_fingerprint = active_fingerprint

                # Keep checking mismatched children on every cycle. A job that
                # was active at first detection must still be restarted after it drains.
                for cid, proc in list(children.items()):
                    if proc.poll() is None and child_fingerprints.get(cid) != effective_fingerprint:
                        if creator_has_active_work(cid):
                            runtime_update(cid, last_seen=now,
                                           last_error="Code update pending; draining active production work.")
                            continue
                        stop_child(cid, proc, "Shared Creator/engine source update.")
                        children.pop(cid, None)
                        child_fingerprints.pop(cid, None)
                        restart_at[cid] = time.time() + 1

                for cid in list(children):
                    if cid not in wanted:
                        registry_error = errors.get(cid)
                        if registry_error:
                            policy = lifecycle_error_policy(registry_error)
                            if policy == "preserve_existing_child":
                                proc = children[cid]
                                if proc.poll() is None:
                                    runtime_update(cid, last_seen=now, last_error=registry_error)
                                    print("DEGRADED CONFIG; KEEPING LIVE CREATOR:", cid,
                                          registry_error, flush=True)
                                    continue
                            if policy == "isolate_conflicting_creator":
                                if creator_has_active_work(cid):
                                    runtime_update(cid, last_seen=now,
                                                   last_error="Duplicate Telegram identity; draining only the conflicting Creator.")
                                    continue
                                stop_child(cid, children.pop(cid),
                                           "Duplicate Telegram bot identity; isolating only this conflicting Creator.")
                                child_fingerprints.pop(cid, None)
                                continue
                            # Fail closed: do not stop a live child for an unclassified
                            # registry/configuration error. Admin can repair config while
                            # the current process continues on its already-loaded settings.
                            proc = children[cid]
                            if proc.poll() is None:
                                runtime_update(cid, last_seen=now, last_error=registry_error)
                                continue
                        # No registry error means Admin intentionally disabled this
                        # Creator/runtime or entered Recovery Mode: drain before stop.
                        if creator_has_active_work(cid):
                            runtime_update(cid, last_seen=now,
                                           last_error="OFF requested; draining active production work.")
                            continue
                        stop_child(
                            cid, children.pop(cid),
                            "Stopped by Recovery Mode or Admin lifecycle setting."
                        )
                        child_fingerprints.pop(cid, None)

                for cid, spec in (wanted.items() if not rotation_requested else []):
                    proc = children.get(cid)

                    if proc is not None and proc.poll() is None:
                        health_state = bot_responsiveness_state(cid, now)
                        if health_state in {"event_loop_stalled", "polling_stopped"}:
                            if creator_has_active_work(cid):
                                runtime_update(
                                    cid, last_seen=now,
                                    last_error="Telegram bot " + health_state
                                               + "; restart withheld while this Creator has active production work."
                                )
                                continue
                            reason = "Restarting unresponsive Creator after verified " + health_state + " health failure."
                            stop_child(cid, proc, reason)
                            children.pop(cid, None)
                            child_fingerprints.pop(cid, None)
                            restart_at[cid] = time.time() + RESTART_DELAY
                            print("RESPONSIVENESS RESTART:", cid, health_state, flush=True)
                            continue
                        if health_state == "telegram_api_unreachable":
                            runtime_update(
                                cid, last_seen=now,
                                last_error="Telegram API probe is failing; keeping the live bot process and retrying."
                            )
                        elif health_state == "telegram_probe_stale":
                            runtime_update(
                                cid, last_seen=now,
                                last_error="Telegram API health probe is stale; process retained pending fresh evidence."
                            )
                        elif health_state == "healthy":
                            runtime_update(cid, last_seen=now, last_error=None)
                        else:
                            runtime_update(cid, last_seen=now)
                        continue

                    if proc is not None:
                        code = proc.poll()
                        if code is not None and creator_has_active_work(cid):
                            if creator_process_group_alive(proc.pid):
                                runtime_update(
                                    cid, last_exit=now,
                                    last_error="Creator parent exited; surviving child process group is still active, so restart is held to prevent duplicate production."
                                )
                                continue
                            # The Creator and every process in its isolated session are
                            # gone. Keep the durable job lease intact, but restart the
                            # bot so its saved-stage recovery loop can reconcile/reclaim
                            # work safely. Provider submission ledgers remain authoritative.
                            runtime_update(
                                cid, last_exit=now,
                                last_error="Creator process group is gone; restarting bot while preserving the saved production lease for safe recovery."
                            )
                        children.pop(cid, None)
                        child_fingerprints.pop(cid, None)
                        runtime_update(
                            cid, last_exit=now,
                            last_error="Process exited with code " + str(code)
                        )
                        restart_at[cid] = time.time() + RESTART_DELAY
                        print("EXIT:", cid, "code:", code, flush=True)

                    if time.time() < restart_at.get(cid, 0):
                        continue

                    orphan_pid = unmanaged_creator_process(cid, spec["base"])
                    if orphan_pid is not None:
                        identified = [
                            item for item in _matching_processes(str(BOT_SCRIPT))
                            if item.get("MYTHVEIL_CREATOR_ID") == cid
                        ]
                        if len(identified) == 1 and identified[0]["pid"] == orphan_pid:
                            try:
                                adopted = AdoptedProcess(orphan_pid)
                                children[cid] = adopted
                                # The orphan's loaded source version is unknown.
                                # Force the normal drain-gated reload path before treating
                                # it as current; never launch a duplicate alongside it.
                                child_fingerprints[cid] = "adopted:unknown"
                                runtime_update(
                                    cid, last_seen=now,
                                    last_error="Existing Creator process adopted; waiting for safe drain before supervised reload."
                                )
                                print("ADOPT:", cid, "existing PID", orphan_pid,
                                      "tracked without duplicate launch.", flush=True)
                                continue
                            except Exception as adopt_error:
                                reason = type(adopt_error).__name__ + ": " + str(adopt_error)[:180]
                        else:
                            reason = "Creator identity is ambiguous; observed matches=" + repr(identified[:8])
                        runtime_update(
                            cid, last_error=("Unmanaged existing Creator process PID "
                                             + str(orphan_pid) + "; adoption held safely: " + reason)
                        )
                        print("ADOPTION HELD:", cid, "PID", orphan_pid, reason, flush=True)
                        continue

                    try:
                        children[cid] = launch(spec)
                        child_fingerprints[cid] = effective_fingerprint
                    except Exception as exc:
                        runtime_update(
                            cid, last_error=type(exc).__name__ + ": " + str(exc)[:250]
                        )
                        restart_at[cid] = time.time() + RESTART_DELAY
                        print("LAUNCH ERROR:", cid, str(exc)[:200], flush=True)

                # A separately confirmed deletion is completed only after the
                # managed process, orphan processes and active reservations are gone.
                for request in pending_deletions():
                    cid = request["creator_id"]
                    if creator_has_active_work(cid):
                        set_deletion_state(request["deletion_id"], "draining",
                                           "Waiting for tracked production work to finish.")
                        continue
                    if cid in children and children[cid].poll() is None:
                        set_deletion_state(request["deletion_id"], "draining",
                                           "Waiting for managed Creator process to stop.")
                        continue
                    try:
                        orphan_pid = unmanaged_creator_process(cid, base_for(cid))
                    except Exception as exc:
                        set_deletion_state(request["deletion_id"], "blocked", str(exc))
                        continue
                    if orphan_pid is not None:
                        set_deletion_state(request["deletion_id"], "blocked",
                            "Unmanaged Creator process PID " + str(orphan_pid) + " remains; no data was deleted.")
                        continue
                    try:
                        print("CREATOR DELETE COMPLETE:", complete_creator_deletion(request), flush=True)
                    except Exception as exc:
                        set_deletion_state(request["deletion_id"], "blocked",
                                           type(exc).__name__ + ": " + str(exc))
                        print("CREATOR DELETE BLOCKED:", cid, str(exc)[:250], flush=True)

                for cid, error in errors.items():
                    runtime_update(cid, last_seen=now, last_error=error)

                if rotation_requested:
                    for cid, proc in list(children.items()):
                        if proc.poll() is None and creator_has_active_work(cid):
                            runtime_update(cid, last_seen=now,
                                           last_error="Scheduled restart waiting for active production work to finish.")
                            continue
                        stop_child(cid, proc, "Four-hour graceful service rotation.")
                        children.pop(cid, None)
                        child_fingerprints.pop(cid, None)
                    if not children:
                        print("SUPERVISOR DRAIN COMPLETE: all Creator children stopped safely.", flush=True)
                        stopping = True

                # Coalesce all source edits into one drain/reload cycle. If more
                # files change while work drains, active_fingerprint advances
                # silently and each Creator restarts once against the newest tree.
                if reload_notice_pending and all(
                    cid in children
                    and children[cid].poll() is None
                    and child_fingerprints.get(cid) == effective_fingerprint
                    for cid in wanted
                ):
                    print("CREATOR SOURCE RELOAD COMPLETE.", flush=True)
                    reload_notice_pending = False

            except Exception as exc:
                print("SUPERVISOR ERROR:", type(exc).__name__, str(exc)[:250], flush=True)

            for _ in range(CHECK_INTERVAL):
                if stopping:
                    break
                time.sleep(1)

    finally:
        for cid, proc in list(children.items()):
            stop_child(cid, proc, "Supervisor shutting down.")
            child_fingerprints.pop(cid, None)
        print("Creator Supervisor stopped.", flush=True)

def _matching_processes(script_path):
    matches = []
    proc_root = Path("/proc")
    for entry in proc_root.iterdir():
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            args = [x.decode("utf-8", "replace") for x in
                    (entry / "cmdline").read_bytes().split(b"\0") if x]
            cwd = str((entry / "cwd").resolve())
            script_match = (
                script_path in args
                or any(script_path in x for x in args)
                or (
                    Path(script_path).name in args
                    and cwd == str(Path(script_path).resolve().parent)
                )
            )
            if script_match:
                status_text = (entry / "status").read_text(encoding="utf-8", errors="replace")
                match = re.search(r"(?m)^PPid:\s*(\d+)", status_text)
                ppid = int(match.group(1)) if match else 0
                env_values = {}
                for item in (entry / "environ").read_bytes().split(b"\0"):
                    if b"=" in item:
                        key, value = item.split(b"=", 1)
                        if key in (b"MYTHVEIL_CREATOR_ID", b"MYTHVEIL_BASE"):
                            env_values[key.decode()] = value.decode("utf-8", "replace")
                matches.append({"pid": int(entry.name), "ppid": ppid, **env_values})
        except (OSError, PermissionError, ProcessLookupError):
            continue
    return matches

def _wait_for_process_state(predicate, description, timeout=35):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.25)
    raise RuntimeError("Timed out waiting for " + description)

def final_restart():
    """One-shot, drain-gated restart of Admin, Supervisor and registered Creator Bots."""
    lock_path = ROOT / "multibot" / ".final-restart.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock = open(lock_path, "a+")
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise RuntimeError("Another final restart is already running.")

    sv_bin = shutil.which("sv")
    if not sv_bin:
        sv_bin = str(Path(os.environ.get("PREFIX", "/data/data/com.termux/files/usr")) / "bin" / "sv")
    if not Path(sv_bin).is_file():
        raise RuntimeError("Termux runit 'sv' command is unavailable; nothing was restarted.")

    migration = subprocess.run(
        [sys.executable, str(ROOT / "multibot" / "control.py"), "init"],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        timeout=30, check=True
    )
    if migration.stdout:
        print("DB schema check:", migration.stdout.strip()[:300], flush=True)
    mode, wanted, errors = desired()
    if mode != "normal":
        raise RuntimeError("System is not in NORMAL mode; no restart was attempted.")
    if errors:
        raise RuntimeError("Creator registry has blocked entries: " + repr(errors))
    with connect() as db:
        running = db.execute("""
            SELECT job_id,creator_id,updated_at,work_phase FROM standalone_quota_usage
            WHERE work_active=1 ORDER BY creator_id,job_id
        """).fetchall()
        if running:
            details = "; ".join(
                f"{r['creator_id']}:{r['job_id']} phase={r['work_phase']} (updated {r['updated_at']})"
                for r in running
            )
            raise RuntimeError("Restart refused: active production reservations remain: " + details)
        admin_token = Path.home() / "hiddenwhy-admin" / "secrets" / "admin_bot_token.txt"
        if not admin_token.is_file() or not admin_token.stat().st_size:
            raise RuntimeError("Admin Bot token file is missing; no restart was attempted.")

    creator_script = str(BOT_SCRIPT)
    admin_script = str(ROOT / "admin" / "legacy_admin" / "admin_bot.py")
    supervisor_script = str(ROOT / "multibot" / "supervisor.py")

    def call_sv(action, service):
        result = subprocess.run(
            [sv_bin, action, service], text=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            timeout=15, check=False
        )
        print("sv", action, service, "=>", (result.stdout or "").strip()[:300], flush=True)
        if result.returncode != 0:
            raise RuntimeError("runit command failed: " + action + " " + service)

    print("Preflight passed. Enabled creators:", ", ".join(sorted(wanted)) or "none", flush=True)
    try:
        print("Stopping Creator Supervisor first so managed children drain and exit.", flush=True)
        call_sv("down", "mythveil-creator")
        call_sv("down", "mythveil-admin")
        _wait_for_process_state(
            lambda: not _matching_processes(supervisor_script),
            "Creator Supervisor to stop"
        )
        _wait_for_process_state(
            lambda: not _matching_processes(admin_script),
            "Admin Bot to stop"
        )
    
        # Remove only residual processes running the exact Creator Bot script.
        # Signal individual PIDs, never the terminal/session process group.
        leftovers = _matching_processes(creator_script)
        for item in leftovers:
            try:
                os.kill(item["pid"], signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            _wait_for_process_state(
                lambda: not _matching_processes(creator_script),
                "all old Creator Bot processes to exit",
                timeout=12
            )
        except RuntimeError:
            pass
    
        leftovers = _matching_processes(creator_script)
        for item in leftovers:
            try:
                os.kill(item["pid"], signal.SIGKILL)
            except ProcessLookupError:
                pass
        _wait_for_process_state(
            lambda: not _matching_processes(creator_script),
            "all old Creator Bot processes to be gone",
            timeout=8
        )
    except Exception:
        subprocess.run([sv_bin, "up", "mythveil-admin"], check=False,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
        subprocess.run([sv_bin, "up", "mythveil-creator"], check=False,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
        raise

    try:
        print("Starting Admin Bot.", flush=True)
        call_sv("up", "mythveil-admin")
        _wait_for_process_state(
            lambda: len(_matching_processes(admin_script)) == 1,
            "exactly one Admin Bot",
            timeout=25
        )
        print("Starting Creator Supervisor.", flush=True)
        call_sv("up", "mythveil-creator")
        _wait_for_process_state(
            lambda: len(_matching_processes(supervisor_script)) == 1
                    and len(_matching_processes(creator_script)) == len(wanted),
            "Supervisor and registered Creator Bots",
            timeout=50
        )
        supervisor_pid = _matching_processes(supervisor_script)[0]["pid"]
        children = _matching_processes(creator_script)
        actual = {}
        for item in children:
            cid = item.get("MYTHVEIL_CREATOR_ID")
            if not cid:
                raise RuntimeError("A restarted Creator process has no MYTHVEIL_CREATOR_ID.")
            if item["ppid"] != supervisor_pid:
                raise RuntimeError("Creator " + cid + " is not a child of the single Supervisor.")
            if cid in actual:
                raise RuntimeError("Duplicate Creator process detected for " + cid)
            actual[cid] = item["pid"]
        if set(actual) != set(wanted):
            raise RuntimeError("Creator process set mismatch. Expected "
                               + repr(sorted(wanted)) + ", got " + repr(sorted(actual)))
        if len(_matching_processes(admin_script)) != 1 or len(_matching_processes(supervisor_script)) != 1:
            raise RuntimeError("Admin/Supervisor singleton verification failed.")
        print("FINAL RESTART VERIFIED: one Admin Bot, one Supervisor, and one process per enabled Creator.",
              flush=True)
        for cid, pid in sorted(actual.items()):
            print("CREATOR ONLINE:", cid, "PID", pid, flush=True)
    except Exception:
        # Best-effort restoration if startup verification fails; no retry loop.
        subprocess.run([sv_bin, "up", "mythveil-admin"], check=False,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
        subprocess.run([sv_bin, "up", "mythveil-creator"], check=False,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=15)
        raise

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--final-restart", action="store_true")
    args = parser.parse_args()
    if args.final_restart:
        final_restart()
    elif args.run:
        run()
    else:
        dry_run()
