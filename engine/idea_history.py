"""Creator-isolated, cross-workflow idea history and novelty filtering."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
import re
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path


def history_path(creator_id: str, state_dir=None) -> Path:
    creator_id = str(creator_id or "").strip()
    if not creator_id:
        raise ValueError("A Creator ID is required for idea history.")
    root = Path(state_dir) if state_dir is not None else Path.home() / "Mythveil" / "creator" / "inbox"
    key = hashlib.sha256(creator_id.encode("utf-8")).hexdigest()[:12]
    return root / ("topic_history_" + key + ".json")


def normalise(value) -> str:
    return re.sub(r"[^a-z0-9]+", " ", str(value or "").casefold()).strip()


def words(value) -> set[str]:
    ignored = {
        "about", "after", "again", "also", "among", "and", "are", "because",
        "before", "being", "between", "could", "does", "each", "from", "have",
        "into", "its", "just", "more", "most", "other", "over", "same", "some",
        "such", "than", "that", "their", "them", "then", "there", "these",
        "they", "this", "through", "under", "very", "when", "where", "which",
        "while", "with", "would", "your", "will", "were", "what", "who", "why",
        "how", "the", "for", "not", "but", "you", "his", "her", "she", "him",
        "our", "out", "one", "two", "can", "may", "might", "must", "was",
        "has", "had", "all", "any", "once", "only", "story", "fiction",
        "fictional", "whatif",
    }
    return {word for word in normalise(value).split() if len(word) > 2 and word not in ignored}


def _combined(item: dict) -> str:
    title = str(item.get("title") or "")
    premise = str(item.get("premise") or item.get("angle") or item.get("description") or "")
    return normalise(title + " " + premise)


def is_duplicate(candidate: dict, history, *, title_threshold=0.88, content_threshold=0.78) -> bool:
    title = normalise(candidate.get("title"))
    content = _combined(candidate)
    if not title:
        return True
    candidate_words = words(content)
    for old in history or ():
        if not isinstance(old, dict):
            continue
        old_title = normalise(old.get("title"))
        old_content = _combined(old)
        candidate_premise = normalise(
            candidate.get("premise") or candidate.get("angle") or candidate.get("description")
        )
        old_premise = normalise(
            old.get("premise") or old.get("angle") or old.get("description")
        )
        if not old_title:
            continue
        if title == old_title:
            return True
        if SequenceMatcher(None, title, old_title).ratio() >= title_threshold:
            return True
        if (
            candidate_premise and old_premise
            and SequenceMatcher(None, candidate_premise, old_premise).ratio() >= 0.70
        ):
            return True
        if content and old_content and SequenceMatcher(None, content, old_content).ratio() >= content_threshold:
            return True
        old_words = words(old_content)
        if len(candidate_words) >= 6 and len(old_words) >= 6:
            union = candidate_words | old_words
            overlap = candidate_words & old_words
            if union and len(overlap) >= 7 and len(overlap) / len(union) >= 0.55:
                return True
    return False


def load_history(creator_id: str, state_dir=None, limit=1200) -> list[dict]:
    path = history_path(creator_id, state_dir)
    try:
        if path.is_symlink() or not path.is_file():
            return []
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if not isinstance(data, list):
        return []
    rows = [
        item for item in data
        if isinstance(item, dict)
        and (not item.get("creator_id") or item.get("creator_id") == creator_id)
    ]
    return rows[-max(1, int(limit)):]


def format_recent_history(history, limit=30, premise_chars=150) -> str:
    lines = []
    for item in list(history or [])[-max(1, int(limit)):]:
        if not isinstance(item, dict):
            continue
        title = " ".join(str(item.get("title") or "").split())[:220]
        premise = " ".join(str(item.get("premise") or item.get("angle") or "").split())
        workflow = str(item.get("workflow") or "previous suggestion").replace("_", " ")[:24]
        if title:
            suffix = (" — " + premise[:premise_chars]) if premise else ""
            lines.append(f"- [{workflow}] {title}{suffix}")
    return "\n".join(lines)


def choose_search_focus(history, workflow="trends") -> str:
    """Rotate discovery lenses as a Creator's shared idea history grows."""
    lanes = (
        "unexpected natural adaptations and ecological relationships",
        "engineering trade-offs, overlooked inventions and design failures",
        "archaeological evidence, material culture and overlooked historical details",
        "human behaviour, perception, social systems and everyday psychology",
        "space, earth science, infrastructure and unusual physical mechanisms",
    )
    offsets = {"trends": 0, "how": 1, "whatif": 3}
    index = (len(history or []) // 3 + offsets.get(str(workflow).lower(), 0)) % len(lanes)
    return lanes[index]


def filter_ideas(candidates, history, *, minimum=1):
    accepted = []
    rejected = 0
    for item in candidates or []:
        if not isinstance(item, dict):
            rejected += 1
            continue
        if is_duplicate(item, list(history or []) + accepted):
            rejected += 1
            continue
        accepted.append(item)
    if len(accepted) < minimum:
        raise ValueError(
            "Not enough genuinely fresh ideas after cross-workflow duplicate filtering "
            f"(accepted={len(accepted)}, rejected={rejected}, required={minimum})."
        )
    return accepted, rejected


def record_ideas(creator_id: str, ideas, workflow: str, state_dir=None, status="shown") -> int:
    """Append history under an inter-process lock; atomic replace protects readers."""
    path = history_path(creator_id, state_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    added = 0
    with lock_path.open("a+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            current = load_history(creator_id, state_dir, limit=5000)
            seen = {
                (normalise(item.get("title")), normalise(item.get("premise") or item.get("angle")))
                for item in current
            }
            now = datetime.now(timezone.utc).isoformat()
            for item in ideas or []:
                if not isinstance(item, dict):
                    continue
                title = " ".join(str(item.get("title") or "").split())[:300]
                premise = " ".join(str(item.get("premise") or item.get("angle") or "").split())[:5000]
                if not title:
                    continue
                key = (normalise(title), normalise(premise))
                if key in seen:
                    continue
                seen.add(key)
                current.append({
                    "creator_id": creator_id,
                    "workflow": str(workflow or "unknown")[:40],
                    "title": title,
                    "niche": str(item.get("niche") or item.get("area") or "")[:120],
                    "area": str(item.get("area") or item.get("niche") or "")[:120],
                    "premise": premise,
                    "url": str(item.get("url") or "")[:1000],
                    "status": status,
                    "recorded_at": now,
                })
                added += 1
            current = current[-1200:]
            temp = path.with_name(path.name + ".tmp")
            temp.write_text(json.dumps(current, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.replace(temp, path)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    return added

# Durable Telegram idea sessions survive Creator process replacement.
_IDEA_SESSION_SCHEMA_LOCK = threading.RLock()
_IDEA_SESSION_SCHEMA_READY = set()


def _idea_session_db_path(state_dir=None):
    root = Path(state_dir) if state_dir is not None else Path.home() / "Mythveil" / "creator" / "inbox"
    root.mkdir(parents=True, exist_ok=True)
    path = root / "idea_sessions.sqlite3"
    if path.is_symlink():
        raise PermissionError("Refusing to use a symlink for idea sessions.")
    return path


def _idea_session_connect(state_dir=None):
    """Open the shared session DB without running schema DDL on every read.

    Repeating journal-mode changes and CREATE INDEX statements on every
    connection caused avoidable writer-lock contention when Creator workers
    handled callbacks and /why retries at the same time. Schema setup is now
    serialized across threads and processes, then cached per process.
    """
    path = _idea_session_db_path(state_dir)
    db = sqlite3.connect(str(path), timeout=45)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA busy_timeout=45000")
        db.execute("PRAGMA synchronous=FULL")
        cache_key = str(path.resolve())
        if cache_key not in _IDEA_SESSION_SCHEMA_READY:
            with _IDEA_SESSION_SCHEMA_LOCK:
                if cache_key not in _IDEA_SESSION_SCHEMA_READY:
                    lock_path = path.with_suffix(path.suffix + ".schema.lock")
                    if lock_path.is_symlink():
                        raise PermissionError("Refusing to use a symlink for the idea-session schema lock.")
                    with lock_path.open("a+") as lock:
                        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
                        try:
                            mode = db.execute("PRAGMA journal_mode").fetchone()
                            if not mode or str(mode[0]).casefold() != "wal":
                                db.execute("PRAGMA journal_mode=WAL")
                            db.execute("""CREATE TABLE IF NOT EXISTS idea_sessions (
                                session_id TEXT PRIMARY KEY, creator_id TEXT NOT NULL,
                                user_id TEXT NOT NULL, chat_id TEXT NOT NULL, workflow TEXT NOT NULL,
                                ideas_json TEXT NOT NULL, states_json TEXT NOT NULL,
                                created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                            )""")
                            db.execute(
                                "CREATE INDEX IF NOT EXISTS idx_idea_sessions_owner "
                                "ON idea_sessions(creator_id,user_id,chat_id,workflow,created_at)"
                            )
                            db.commit()
                            _IDEA_SESSION_SCHEMA_READY.add(cache_key)
                        finally:
                            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        return db
    except Exception:
        db.close()
        raise


def _decode_idea_session(row):
    if row is None:
        return None
    ideas = json.loads(row["ideas_json"])
    records = json.loads(row["states_json"])
    if not isinstance(ideas, list) or not isinstance(records, list) or len(ideas) != len(records):
        return None
    states = [
        str(item.get("status") or "pending") if isinstance(item, dict) else "pending"
        for item in records
    ]
    return {
        "session_id": row["session_id"], "creator_id": row["creator_id"],
        "user_id": row["user_id"], "chat_id": row["chat_id"],
        "workflow": row["workflow"], "ideas": ideas, "states": states,
        "state_records": records, "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def save_idea_session(creator_id, user_id, chat_id, workflow, ideas, state_dir=None):
    creator_id, user_id, chat_id = str(creator_id or "").strip(), str(user_id or "").strip(), str(chat_id or "").strip()
    workflow = str(workflow or "").strip().lower()
    if not creator_id or not user_id or not chat_id or workflow not in {"how", "whatif", "why"}:
        raise ValueError("Creator, Telegram user/chat and valid workflow are required.")
    clean = [
        {"title": str(item.get("title") or "").strip()[:300],
         "angle": str(item.get("angle") or item.get("premise") or "").strip()[:5000]}
        for item in (ideas or []) if isinstance(item, dict) and str(item.get("title") or "").strip()
    ]
    if not clean:
        raise ValueError("At least one valid idea is required.")
    now = datetime.now(timezone.utc).isoformat()
    session_id = uuid.uuid4().hex[:16]
    records = [{"status": "pending", "updated_at": now} for _ in clean]
    payload = (
        session_id, creator_id, user_id, chat_id, workflow,
        json.dumps(clean, ensure_ascii=False),
        json.dumps(records, ensure_ascii=False), now, now
    )
    last_error = None
    for attempt in range(3):
        db = None
        try:
            db = _idea_session_connect(state_dir)
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "INSERT INTO idea_sessions(session_id,creator_id,user_id,chat_id,workflow,ideas_json,states_json,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?)", payload
            )
            db.commit()
            row = db.execute(
                "SELECT * FROM idea_sessions WHERE session_id=? AND creator_id=? AND user_id=? AND chat_id=? AND workflow=?",
                (session_id, creator_id, user_id, chat_id, workflow)
            ).fetchone()
            saved = _decode_idea_session(row)
            if saved is None or saved["ideas"] != clean:
                raise RuntimeError("Idea session commit did not pass same-connection read-back.")
            return session_id
        except Exception as exc:
            last_error = exc
            if db is not None:
                try:
                    db.rollback()
                except Exception:
                    pass
            # A commit may have reached disk even if the caller observed an
            # error immediately afterwards. Recover by the stable session ID
            # before reporting failure or attempting another insert.
            if db is not None:
                try:
                    row = db.execute(
                        "SELECT * FROM idea_sessions WHERE session_id=? AND creator_id=? AND user_id=? AND chat_id=? AND workflow=?",
                        (session_id, creator_id, user_id, chat_id, workflow)
                    ).fetchone()
                    recovered = _decode_idea_session(row)
                    if recovered is not None and recovered["ideas"] == clean:
                        return session_id
                except Exception:
                    pass
            message = str(exc).casefold()
            retryable = isinstance(exc, sqlite3.OperationalError) and (
                "locked" in message or "busy" in message
            )
            if not retryable or attempt == 2:
                break
            time.sleep(0.15 * (2 ** attempt))
        finally:
            if db is not None:
                db.close()
    # One final independent-connection read catches commit-then-error cases.
    try:
        recovered = get_idea_session(
            creator_id, user_id, chat_id, workflow, session_id, state_dir
        )
        if recovered is not None and recovered["ideas"] == clean:
            return session_id
    except Exception:
        pass
    raise RuntimeError(
        "Idea session could not be durably saved and verified: "
        + type(last_error).__name__ + ": " + str(last_error)[:300]
    ) from last_error


def get_idea_session(creator_id, user_id, chat_id, workflow, session_id, state_dir=None):
    db = _idea_session_connect(state_dir)
    try:
        row = db.execute(
            "SELECT * FROM idea_sessions WHERE session_id=? AND creator_id=? AND user_id=? AND chat_id=? AND workflow=?",
            (str(session_id), str(creator_id), str(user_id), str(chat_id), str(workflow).lower())
        ).fetchone()
        return _decode_idea_session(row)
    finally:
        db.close()


def latest_idea_session(creator_id, user_id, chat_id, workflow, state_dir=None):
    db = _idea_session_connect(state_dir)
    try:
        rows = db.execute(
            "SELECT * FROM idea_sessions WHERE creator_id=? AND user_id=? AND chat_id=? AND workflow=? "
            "ORDER BY created_at DESC, rowid DESC LIMIT 500",
            (str(creator_id), str(user_id), str(chat_id), str(workflow).lower())
        ).fetchall()
        now = datetime.now(timezone.utc)
        for row in rows:
            session = _decode_idea_session(row)
            if session is None:
                continue
            try:
                if (now - datetime.fromisoformat(session["created_at"])).total_seconds() > 30 * 86400:
                    continue
            except (TypeError, ValueError):
                continue
            for record in session["state_records"]:
                status = str(record.get("status") or "pending") if isinstance(record, dict) else "pending"
                if status == "pending":
                    return session
                if status == "starting":
                    try:
                        updated = datetime.fromisoformat(record.get("updated_at") or session["updated_at"])
                        if (now - updated).total_seconds() > 600:
                            return session
                    except (TypeError, ValueError):
                        return session
        return None
    finally:
        db.close()


def transition_idea_session_item(
    creator_id, user_id, chat_id, workflow, session_id, index,
    from_states, to_state, state_dir=None
):
    allowed = {str(value) for value in (from_states if isinstance(from_states, (list, tuple, set)) else [from_states])}
    db = _idea_session_connect(state_dir)
    try:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT * FROM idea_sessions WHERE session_id=? AND creator_id=? AND user_id=? AND chat_id=? AND workflow=?",
            (str(session_id), str(creator_id), str(user_id), str(chat_id), str(workflow).lower())
        ).fetchone()
        session = _decode_idea_session(row)
        if session is None or not isinstance(index, int) or not 0 <= index < len(session["states"]):
            db.rollback()
            return False
        records = session["state_records"]
        current = records[index] if isinstance(records[index], dict) else {"status": "pending"}
        current_status = str(current.get("status") or "pending")
        permitted = current_status in allowed
        if not permitted and current_status == "starting" and str(to_state) == "starting":
            try:
                updated = datetime.fromisoformat(current.get("updated_at") or session["updated_at"])
                permitted = (datetime.now(timezone.utc) - updated).total_seconds() > 600
            except (TypeError, ValueError):
                permitted = True
        if not permitted:
            db.rollback()
            return False
        now = datetime.now(timezone.utc).isoformat()
        records[index] = {"status": str(to_state), "updated_at": now}
        db.execute(
            "UPDATE idea_sessions SET states_json=?,updated_at=? WHERE session_id=?",
            (json.dumps(records, ensure_ascii=False), now, str(session_id))
        )
        db.commit()
        return True
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
