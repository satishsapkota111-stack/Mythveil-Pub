"""Canonical Cf/An/Ag names with compatibility for historical stored values.
Cf -> "2d", An -> "3d", Ag -> "ag". Existing historical values remain valid.
"""
from __future__ import annotations

CF = "2d"
AN = "3d"
AG = "ag"

_MODE_ALIASES = {"cf": CF, "2d": CF, "an": AN, "3d": AN, "ag": AG, "agnes": AG}


def normalize_production_mode(value: object) -> str:
    """Return the canonical internal identifier for a Cf, An or Ag mode."""
    if not isinstance(value, str):
        raise ValueError("Production mode must be Cf, An or Ag.")
    mode = _MODE_ALIASES.get(value.strip().casefold())
    if mode is None:
        raise ValueError("Production mode must be Cf, An or Ag.")
    return mode


def production_mode_label(value: object) -> str:
    """Return the canonical user-facing name."""
    mode = normalize_production_mode(value)
    return {CF: "Cf", AN: "An", AG: "Ag"}[mode]

def ensure_ag_mode_schema() -> bool:
    """Upgrade the Admin creators table to accept Ag without losing data."""
    import re
    import sqlite3
    from pathlib import Path

    database = Path.home() / "Mythveil" / "multibot" / "control.db"
    if database.is_symlink() or not database.is_file():
        return False
    with sqlite3.connect(str(database), timeout=15) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=15000")
        db.execute("PRAGMA foreign_keys=ON")
        table = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='creators'"
        ).fetchone()
        if not table or not table["sql"]:
            return False
        ddl = str(table["sql"])
        old_check = re.compile(
            r"CHECK\s*\(\s*production_mode\s+IN\s*\(\s*'2d'\s*,\s*'3d'\s*\)\s*\)",
            re.IGNORECASE,
        )
        if not old_check.search(ddl):
            if re.search(r"production_mode\s+IN\s*\([^)]*'ag'", ddl, re.IGNORECASE):
                return False
            if "production_mode" in ddl and "CHECK" in ddl and "'3d'" in ddl:
                raise RuntimeError("Ag mode migration held: unknown production_mode CHECK.")
            return False
        updated_ddl, count = old_check.subn(
            "CHECK(production_mode IN ('2d','3d','ag'))", ddl, count=1
        )
        if count != 1:
            raise RuntimeError("Ag mode migration could not isolate the production_mode CHECK.")
        create_sql = updated_ddl.replace(
            "CREATE TABLE creators", "CREATE TABLE creators__ag_migration", 1
        )
        if create_sql == updated_ddl:
            raise RuntimeError("Ag mode migration could not identify the creators table DDL.")
        columns = [row["name"] for row in db.execute("PRAGMA table_info(creators)").fetchall()]
        if not columns or "creator_id" not in columns or "production_mode" not in columns:
            raise RuntimeError("Ag mode migration found an incomplete creators table.")
        quoted = ",".join('"' + name.replace('"', '""') + '"' for name in columns)
        preserved = db.execute("""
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
                "INSERT INTO creators__ag_migration (" + quoted + ") "
                "SELECT " + quoted + " FROM creators"
            )
            db.execute("DROP TABLE creators")
            db.execute("ALTER TABLE creators__ag_migration RENAME TO creators")
            for item in preserved:
                db.execute(item["sql"])
            violations = db.execute("PRAGMA foreign_key_check").fetchall()
            if violations:
                raise RuntimeError("Ag migration foreign-key check failed; rollback: " + repr([tuple(x) for x in violations[:5]]))
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.execute("PRAGMA foreign_keys=ON")
    return True


# Admin imports this module before starting its controls; migrate once before
# the Admin mode selector can persist an Ag assignment.
AG_MODE_SCHEMA_MIGRATED = ensure_ag_mode_schema()

def agnes_configuration_status() -> str:
    """Return key readiness only; never expose or log the secret itself."""
    import json
    import os
    import stat
    from pathlib import Path

    if (os.environ.get("MYTHVEIL_AGNES_API_KEY") or os.environ.get("AGNES_API_KEY") or "").strip():
        return "configured"
    directory = Path.home() / ".config" / "mythveil"
    config = directory / "agnes.json"
    if directory.is_symlink() or config.is_symlink():
        return "unsafe_path"
    if not config.is_file():
        return "missing"
    try:
        if stat.S_IMODE(config.stat().st_mode) & 0o077:
            return "unsafe_permissions"
        value = json.loads(config.read_text(encoding="utf-8"))
    except Exception:
        return "invalid_config"
    if not isinstance(value, dict) or set(value) != {"provider", "api_key"}:
        return "invalid_config"
    key = value.get("api_key")
    return "configured" if isinstance(key, str) and bool(key.strip()) else "missing_key"


AGNES_CONFIG_STATUS = agnes_configuration_status()
print("AGNES_CONFIG_STATUS=" + AGNES_CONFIG_STATUS)

