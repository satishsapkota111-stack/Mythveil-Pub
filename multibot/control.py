#!/usr/bin/env python3
import argparse
import sqlite3
import time
import re
from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parent
DB = ROOT / "control.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS system_state (
    id INTEGER PRIMARY KEY CHECK(id=1),
    mode TEXT NOT NULL CHECK(mode IN ('normal','recovery')),
    updated_at INTEGER NOT NULL
);
INSERT OR IGNORE INTO system_state VALUES (1,'recovery',strftime('%s','now'));

CREATE TABLE IF NOT EXISTS creators (
    creator_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    niche TEXT NOT NULL,
    bot_token_file TEXT,
    telegram_bot_id TEXT UNIQUE,
    telegram_chat_id TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    production_authorized INTEGER NOT NULL DEFAULT 0,
    youtube_authorized INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS shifts (
    shift_id INTEGER PRIMARY KEY AUTOINCREMENT,
    creator_id TEXT NOT NULL REFERENCES creators(creator_id),
    start_at INTEGER NOT NULL,
    end_at INTEGER NOT NULL,
    priority INTEGER NOT NULL DEFAULT 5,
    status TEXT NOT NULL DEFAULT 'pending'
      CHECK(status IN ('pending','approved','denied','cancelled')),
    requested_at INTEGER NOT NULL,
    approved_by TEXT,
    decision_at INTEGER,
    CHECK(end_at > start_at)
);

CREATE TABLE IF NOT EXISTS approvals (
    approval_id INTEGER PRIMARY KEY AUTOINCREMENT,
    creator_id TEXT NOT NULL,
    action TEXT NOT NULL,
    details TEXT,
    status TEXT NOT NULL DEFAULT 'pending'
      CHECK(status IN ('pending','approved','denied')),
    requested_at INTEGER NOT NULL,
    decided_by TEXT,
    decision_at INTEGER
);

CREATE TABLE IF NOT EXISTS bot_runtime (
    bot_key TEXT PRIMARY KEY,
    enabled INTEGER NOT NULL DEFAULT 1,
    last_seen INTEGER,
    last_start INTEGER,
    last_exit INTEGER,
    last_error TEXT
);

CREATE TABLE IF NOT EXISTS audit (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    actor TEXT NOT NULL,
    event TEXT NOT NULL,
    details TEXT,
    created_at INTEGER NOT NULL
);
"""

def connect():
    db = sqlite3.connect(DB)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db

def audit(db, actor, event, details=""):
    db.execute(
        "INSERT INTO audit(actor,event,details,created_at) VALUES(?,?,?,?)",
        (actor, event, details, int(time.time()))
    )


def migrate_creator_production_mode_constraint(db) -> bool:
    """Migrate legacy Ag mode constraints and rows to the supported St mode."""
    table = db.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='creators'"
    ).fetchone()
    if not table or not table["sql"]:
        return False
    ddl = str(table["sql"])
    mode_check = re.compile(
        r"CHECK\s*\(\s*production_mode\s+IN\s*\(\s*'2d'\s*,\s*'3d'"
        r"(?:\s*,\s*'(?:ag|st)')?\s*\)\s*\)",
        re.IGNORECASE,
    )
    match = mode_check.search(ddl)
    if not match:
        if "production_mode" in ddl and "CHECK" in ddl and "'3d'" in ddl:
            raise RuntimeError("Unrecognized creators.production_mode CHECK; refusing unsafe schema rewrite.")
        return False
    current_values = match.group(0).casefold()
    if "'st'" in current_values and "'ag'" not in current_values:
        return False
    updated_ddl, count = mode_check.subn(
        "CHECK(production_mode IN ('2d','3d','st'))", ddl, count=1
    )
    if count != 1:
        raise RuntimeError("Could not identify exactly one production-mode constraint.")
    # sqlite_master preserves the identifier spelling/quoting used when the
    # table was created. Accept the common SQLite forms while replacing only
    # the table declaration prefix; never perform a broad text substitution.
    create_sql, rename_count = re.subn(
        r'(?is)^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?'
        r'(?:"creators"|\x60creators\x60|\[creators\]|creators)(?=\s|\()',
        "CREATE TABLE creators__st_migration",
        updated_ddl,
        count=1,
    )
    if rename_count != 1:
        raise RuntimeError(
            "Could not safely identify the creators table declaration for migration."
        )
    columns = [row["name"] for row in db.execute("PRAGMA table_info(creators)").fetchall()]
    if not columns or "creator_id" not in columns or "production_mode" not in columns:
        raise RuntimeError("Creators table is missing required migration columns.")
    quoted = ",".join('"' + name.replace('"', '""') + '"' for name in columns)
    select_values = []
    for name in columns:
        safe_name = '"' + name.replace('"', '""') + '"'
        if name == "production_mode":
            select_values.append(
                "CASE WHEN lower(" + safe_name + ")='ag' THEN 'st' ELSE " + safe_name + " END"
            )
        else:
            select_values.append(safe_name)
    objects = db.execute("""
        SELECT sql FROM sqlite_master
        WHERE tbl_name='creators' AND type IN ('index','trigger') AND sql IS NOT NULL
        ORDER BY type,name
    """).fetchall()
    db.commit()
    db.execute("PRAGMA foreign_keys=OFF")
    try:
        db.execute("BEGIN IMMEDIATE")
        db.execute(create_sql)
        db.execute(
            "INSERT INTO creators__st_migration (" + quoted + ") "
            "SELECT " + ",".join(select_values) + " FROM creators"
        )
        db.execute("DROP TABLE creators")
        db.execute("ALTER TABLE creators__st_migration RENAME TO creators")
        for item in objects:
            db.execute(item["sql"])
        violations = db.execute("PRAGMA foreign_key_check").fetchall()
        if violations:
            raise RuntimeError("St migration found foreign-key violations; rolling back: " + repr([tuple(x) for x in violations[:5]]))
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.execute("PRAGMA foreign_keys=ON")
    return True


def ensure_creator_production_modes():
    """Apply the St schema migration when the Admin/Creator database exists."""
    if not DB.is_file():
        return False
    with connect() as db:
        columns = {row["name"] for row in db.execute("PRAGMA table_info(creators)").fetchall()}
        if "production_mode" not in columns:
            return False
        return migrate_creator_production_mode_constraint(db)

def init():
    with connect() as db:
        db.executescript(SCHEMA)
        db.executescript("""
          CREATE TABLE IF NOT EXISTS creator_deletion_requests(
            deletion_id INTEGER PRIMARY KEY AUTOINCREMENT,
            creator_id TEXT NOT NULL,
            requested_by TEXT NOT NULL,
            requested_at INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending'
              CHECK(status IN ('pending','draining','blocked','complete','cancelled')),
            last_error TEXT,
            completed_at INTEGER
          );
          CREATE UNIQUE INDEX IF NOT EXISTS one_active_creator_deletion
          ON creator_deletion_requests(creator_id)
          WHERE status IN ('pending','draining','blocked');
          CREATE TABLE IF NOT EXISTS standalone_quota_usage(
            job_id TEXT PRIMARY KEY,
            creator_id TEXT NOT NULL,
            status TEXT NOT NULL CHECK(
              status IN ('running','completed','failed','cancelled')
            ),
            enqueued_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            work_active INTEGER NOT NULL DEFAULT 0,
            work_phase TEXT,
            work_heartbeat REAL
          );
          CREATE INDEX IF NOT EXISTS idx_standalone_quota_creator
          ON standalone_quota_usage(creator_id,status,enqueued_at);
        """)
        usage_columns = {
            row["name"] for row in db.execute("PRAGMA table_info(standalone_quota_usage)")
        }
        if "work_active" not in usage_columns:
            db.execute("ALTER TABLE standalone_quota_usage ADD COLUMN work_active INTEGER NOT NULL DEFAULT 0")
        if "work_phase" not in usage_columns:
            db.execute("ALTER TABLE standalone_quota_usage ADD COLUMN work_phase TEXT")
        if "work_heartbeat" not in usage_columns:
            db.execute("ALTER TABLE standalone_quota_usage ADD COLUMN work_heartbeat REAL")

        deletion_ddl = db.execute("""
          SELECT sql FROM sqlite_master
          WHERE type='table' AND name='creator_deletion_requests'
        """).fetchone()
        if deletion_ddl and "'cancelled'" not in (deletion_ddl[0] or ""):
            db.execute("DROP INDEX IF EXISTS one_active_creator_deletion")
            db.execute("ALTER TABLE creator_deletion_requests RENAME TO creator_deletion_requests_old")
            db.execute("""
              CREATE TABLE creator_deletion_requests(
                deletion_id INTEGER PRIMARY KEY AUTOINCREMENT,
                creator_id TEXT NOT NULL,
                requested_by TEXT NOT NULL,
                requested_at INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending'
                  CHECK(status IN ('pending','draining','blocked','complete','cancelled')),
                last_error TEXT,
                completed_at INTEGER
              )
            """)
            db.execute("""
              INSERT INTO creator_deletion_requests
              (deletion_id,creator_id,requested_by,requested_at,status,last_error,completed_at)
              SELECT deletion_id,creator_id,requested_by,requested_at,status,last_error,completed_at
              FROM creator_deletion_requests_old
            """)
            db.execute("DROP TABLE creator_deletion_requests_old")
            db.execute("""
              CREATE UNIQUE INDEX one_active_creator_deletion
              ON creator_deletion_requests(creator_id)
              WHERE status IN ('pending','draining','blocked')
            """)
        columns = {
            row["name"] for row in
            db.execute("PRAGMA table_info(creators)").fetchall()
        }
        if "production_authorized" not in columns:
            db.execute("""
              ALTER TABLE creators
              ADD COLUMN production_authorized INTEGER NOT NULL DEFAULT 0
            """)

        columns = {
            row["name"] for row in
            db.execute("PRAGMA table_info(creators)").fetchall()
        }
        if "access_policy" not in columns:
            db.execute("""
              ALTER TABLE creators
              ADD COLUMN access_policy TEXT NOT NULL DEFAULT 'approval'
            """)
        if "quota_limit" not in columns:
            db.execute("""
              ALTER TABLE creators ADD COLUMN quota_limit INTEGER
            """)

        if "quota_reset_at" not in columns:
            db.execute("""
              ALTER TABLE creators
              ADD COLUMN quota_reset_at REAL NOT NULL DEFAULT 0
            """)
            db.execute("""
              UPDATE creators SET quota_reset_at=?
              WHERE quota_reset_at=0
            """, (time.time(),))

        columns = {
            row["name"] for row in
            db.execute("PRAGMA table_info(creators)").fetchall()
        }
        if "production_mode" not in columns:
            # Preserve historical SQLite values: 2d maps to Cf and 3d maps to An.
            # Admin normalizes all new user input before storing these identifiers.
            db.execute("""
              ALTER TABLE creators
              ADD COLUMN production_mode TEXT NOT NULL DEFAULT '2d'
              CHECK(production_mode IN ('2d','3d'))
            """)

        migrate_creator_production_mode_constraint(db)

        # production_mode is an Admin-owned persistent assignment.
        # Never normalize existing rows during init: doing so silently overwrites
        # Admin changes every time the control service or supervisor initializes.
        # The DEFAULT applies only when a new creator row is inserted without a mode.

        # Existing non-trusted creators receive zero new credits until approved.
        db.execute("""
          UPDATE creators SET quota_limit=0
          WHERE access_policy!='trusted' AND quota_limit IS NULL
        """)

        db.execute("""
          CREATE TABLE IF NOT EXISTS quota_grants (
            grant_id INTEGER PRIMARY KEY AUTOINCREMENT,
            creator_id TEXT NOT NULL,
            videos INTEGER NOT NULL CHECK(videos BETWEEN 1 AND 10),
            granted_by TEXT NOT NULL,
            granted_at INTEGER NOT NULL,
            approval_id INTEGER
          )
        """)

        db.execute("""
          CREATE UNIQUE INDEX IF NOT EXISTS one_pending_access_request
          ON approvals(creator_id,action)
          WHERE status='pending' AND action='production_access'
        """)
        db.execute("""
          INSERT OR IGNORE INTO bot_runtime(bot_key,enabled)
          VALUES('admin',1)
        """)
        audit(db, "system", "database_initialized")
    print("PASS: Multi-bot control database initialized.")
    print("Supervisor starts in RECOVERY mode for safety.")

def parse_time(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError("Time must include timezone, e.g. +09:00 or Z")
    return int(dt.timestamp())

def add_creator(args):
    with connect() as db:
        db.execute("""
          INSERT INTO creators
          (creator_id,display_name,niche,bot_token_file,telegram_bot_id,
           telegram_chat_id,created_at,access_policy,quota_limit)
          VALUES(?,?,?,?,?,?,?,?,?)
        """, (args.id,args.name,args.niche,args.token_file,
              args.bot_id,args.chat_id,int(time.time()),"approval",0))
        db.execute("""
          INSERT OR IGNORE INTO bot_runtime(bot_key,enabled)
          VALUES(?,1)
        """, ("creator:" + args.id,))
        audit(db,"admin","creator_registered",args.id)
    print("Creator registered:", args.id)

def request_access(args):
    with connect() as db:
        creator = db.execute("""
          SELECT enabled,production_authorized,access_policy
          FROM creators WHERE creator_id=?
        """, (args.id,)).fetchone()
        if not creator or not creator["enabled"]:
            raise ValueError("Creator not found or disabled.")
        if creator["access_policy"] == "disabled":
            raise ValueError("Production access is disabled by Admin.")
        if creator["production_authorized"]:
            print("Production access is already authorized.")
            return
        pending = db.execute("""
          SELECT approval_id FROM approvals
          WHERE creator_id=? AND action='production_access'
            AND status='pending'
        """, (args.id,)).fetchone()
        if pending:
            print("Access request is already pending:", pending["approval_id"])
            return
        cur = db.execute("""
          INSERT INTO approvals
          (creator_id,action,details,status,requested_at)
          VALUES(?, 'production_access', ?, 'pending', ?)
        """, (args.id, args.details, int(time.time())))
        audit(db, "creator:"+args.id, "production_access_requested",
              str(cur.lastrowid))
        print("Production access request:", cur.lastrowid)
        print("Status: PENDING ADMIN APPROVAL")

def decide_access(args, approved):
    with connect() as db:
        row = db.execute("""
          SELECT * FROM approvals
          WHERE approval_id=? AND action='production_access'
        """, (args.approval_id,)).fetchone()
        if not row or row["status"] != "pending":
            raise ValueError("Pending production access request not found.")
        status = "approved" if approved else "denied"
        videos = getattr(args, "videos", None)

        if approved and (videos is None or not 1 <= videos <= 10):
            raise ValueError("Admin approval must grant between 1 and 10 videos.")

        db.execute("""
          UPDATE approvals SET status=?,decided_by=?,decision_at=?
          WHERE approval_id=?
        """, (status,args.admin,int(time.time()),args.approval_id))

        if approved:
            db.execute("""
              UPDATE creators
              SET production_authorized=1,
                  access_policy='approval',
                  quota_limit=?,
                  quota_reset_at=?
              WHERE creator_id=?
            """, (videos,time.time(),row["creator_id"]))

            db.execute("""
              INSERT INTO quota_grants
              (creator_id,videos,granted_by,granted_at,approval_id)
              VALUES(?,?,?,?,?)
            """, (row["creator_id"],videos,args.admin,
                  int(time.time()),args.approval_id))

        audit(db,args.admin,"production_access_"+status,
              f'{row["creator_id"]}; videos={videos if approved else 0}')
    print("Creator:", row["creator_id"])
    print("Production access:", status.upper())

def revoke_access(args):
    with connect() as db:
        cur = db.execute("""
          UPDATE creators
          SET production_authorized=0,access_policy='disabled'
          WHERE creator_id=?
        """, (args.id,))
        if cur.rowcount == 0:
            raise ValueError("Creator not found.")
        audit(db,args.admin,"production_access_revoked",args.id)
    print("Production access REVOKED:",args.id)
    print("Queued jobs are preserved; new jobs cannot start.")


def set_creator_policy(args):
    with connect() as db:
        creator = db.execute(
            "SELECT creator_id FROM creators WHERE creator_id=?",
            (args.id,)
        ).fetchone()
        if not creator:
            raise ValueError("Creator not found.")

        if args.policy == "trusted":
            db.execute("""
              UPDATE creators
              SET access_policy='trusted',production_authorized=1
              WHERE creator_id=?
            """, (args.id,))
        else:
            db.execute("""
              UPDATE creators
              SET access_policy=?,production_authorized=0
              WHERE creator_id=?
            """, (args.policy,args.id))

        audit(db,args.admin,"creator_policy_changed",
              args.id+":"+args.policy)

    print("Creator:",args.id)
    print("Policy:",args.policy.upper())
    print("Quota: unchanged (use the quota controls to change it)")


def quota_set(args):
    with connect() as db:
        creator = db.execute("""
          SELECT access_policy FROM creators WHERE creator_id=?
        """, (args.id,)).fetchone()
        if not creator:
            raise ValueError("Creator not found.")
        if creator["access_policy"] == "disabled":
            raise ValueError("Creator is disabled. Change its policy first.")

        reserved = db.execute("""
          SELECT COUNT(*) FROM standalone_quota_usage
          WHERE creator_id=? AND status='running'
        """, (args.id,)).fetchone()[0]

        if args.videos < reserved:
            raise ValueError(
                f"Cannot set quota below {reserved} currently reserved videos."
            )

        db.execute("""
          UPDATE creators
          SET quota_limit=?,production_authorized=1,quota_reset_at=?
          WHERE creator_id=?
        """, (args.videos,time.time(),args.id))

        audit(db,args.admin,"creator_quota_set",
              f"{args.id}:{args.videos}")

    print("Quota set:",args.id,args.videos,"videos")


def quota_grant(args):
    with connect() as db:
        creator = db.execute("""
          SELECT access_policy,quota_limit FROM creators
          WHERE creator_id=?
        """, (args.id,)).fetchone()

        if not creator:
            raise ValueError("Creator not found.")
        if creator["access_policy"] == "disabled":
            raise ValueError("Creator is disabled.")
        if creator["quota_limit"] is None:
            raise ValueError("Creator is unlimited already; no extra credits needed.")

        db.execute("""
          UPDATE creators
          SET quota_limit=quota_limit+?,production_authorized=1,
              quota_reset_at=CASE WHEN quota_reset_at=0
                                  THEN ? ELSE quota_reset_at END
          WHERE creator_id=?
        """, (args.videos,time.time(),args.id))

        db.execute("""
          INSERT INTO quota_grants
          (creator_id,videos,granted_by,granted_at)
          VALUES(?,?,?,?)
        """, (args.id,args.videos,args.admin,int(time.time())))

        audit(db,args.admin,"creator_quota_granted",
              f"{args.id}:{args.videos}")

    print("Additional credits granted:",args.id,args.videos)


def set_mode(args):
    with connect() as db:
        db.execute(
            "UPDATE system_state SET mode=?,updated_at=? WHERE id=1",
            (args.mode,int(time.time()))
        )
        audit(db,"admin","supervisor_mode_changed",args.mode)
    print("Supervisor mode:", args.mode.upper())
    if args.mode == "recovery":
        print("All managed bots are marked for shutdown by the Supervisor.")
        print("Automatic restarts are disabled.")

def status():
    with connect() as db:
        mode = db.execute(
            "SELECT mode FROM system_state WHERE id=1"
        ).fetchone()["mode"]
        print("SUPERVISOR MODE:", mode.upper())
        print("\nCREATORS")
        for r in db.execute("""
          SELECT creator_id,display_name,niche,enabled,
                 access_policy,production_authorized,quota_limit,
                 youtube_authorized,production_mode
          FROM creators ORDER BY creator_id
        """):
            print(dict(r))
        print("\nSHIFT SCHEDULING: DISABLED (historical records retained)")
        print("\nPENDING APPROVALS")
        for r in db.execute("""
          SELECT approval_id,creator_id,action
          FROM approvals WHERE status='pending'
        """):
            print(dict(r))

def main():
    p = argparse.ArgumentParser(description="Mythveil Multi-Bot Control")
    sub = p.add_subparsers(dest="cmd",required=True)

    sub.add_parser("init")
    sub.add_parser("status")

    c = sub.add_parser("creator-add")
    c.add_argument("--id",required=True)
    c.add_argument("--name",required=True)
    c.add_argument("--niche",required=True)
    c.add_argument("--token-file")
    c.add_argument("--bot-id")
    c.add_argument("--chat-id")

    r = sub.add_parser("access-request")
    r.add_argument("--id",required=True)
    r.add_argument("--details",default="Production access requested")

    for name, approved in (("access-approve",True),("access-deny",False)):
        d = sub.add_parser(name)
        d.add_argument("--approval-id",type=int,required=True)
        d.add_argument("--admin",default="local-admin")
        if approved:
            d.add_argument("--videos",type=int,choices=range(1,11),required=True)
        d.set_defaults(approved=approved)

    rv = sub.add_parser("access-revoke")
    rv.add_argument("--id",required=True)
    rv.add_argument("--admin",default="local-admin")

    cp = sub.add_parser("creator-policy")
    cp.add_argument("--id",required=True)
    cp.add_argument("--policy",choices=("trusted","approval","disabled"),required=True)
    cp.add_argument("--admin",default="local-admin")

    qs = sub.add_parser("quota-set")
    qs.add_argument("--id",required=True)
    qs.add_argument("--videos",type=int,choices=range(1,11),required=True)
    qs.add_argument("--admin",default="local-admin")

    qg = sub.add_parser("quota-grant")
    qg.add_argument("--id",required=True)
    qg.add_argument("--videos",type=int,choices=range(1,11),required=True)
    qg.add_argument("--admin",default="local-admin")

    m = sub.add_parser("mode")
    m.add_argument("mode",choices=("normal","recovery"))

    a = p.parse_args()
    if a.cmd == "init": init()
    elif a.cmd == "status": status()
    elif a.cmd == "creator-add": add_creator(a)
    elif a.cmd == "access-request": request_access(a)
    elif a.cmd in ("access-approve","access-deny"):
        decide_access(a,a.approved)
    elif a.cmd == "access-revoke": revoke_access(a)
    elif a.cmd == "creator-policy": set_creator_policy(a)
    elif a.cmd == "quota-set": quota_set(a)
    elif a.cmd == "quota-grant": quota_grant(a)
    elif a.cmd == "mode": set_mode(a)

if __name__ == "__main__":
    main()
