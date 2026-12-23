"""Canonical Cf/An/St production modes with safe legacy snapshot aliases."""
from __future__ import annotations

CF = "2d"
AN = "3d"
ST = "st"
# Transitional source compatibility only. New jobs, labels and routing use ST.
AG = ST

_MODE_ALIASES = {
    "cf": CF, "2d": CF,
    "an": AN, "3d": AN,
    "st": ST, "stickstage": ST,
    "ag": ST, "agnes": ST,
}


def normalize_production_mode(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("Production mode must be Cf, An or St.")
    mode = _MODE_ALIASES.get(value.strip().casefold())
    if mode is None:
        raise ValueError("Production mode must be Cf, An or St.")
    return mode


def production_mode_label(value: object) -> str:
    mode = normalize_production_mode(value)
    return {CF: "Cf", AN: "An", ST: "St"}[mode]


def ensure_production_mode_schema(database_path=None) -> bool:
    """Expand existing Admin mode CHECK safely; retain existing creator rows."""
    import re
    import sqlite3
    from pathlib import Path

    database = Path(database_path).expanduser() if database_path else Path.home() / "Mythveil" / "multibot" / "control.db"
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
        if re.search(r"production_mode\s+IN\s*\([^)]*'st'", ddl, re.I):
            return False
        pattern = re.compile(
            r"CHECK\s*\(\s*production_mode\s+IN\s*\(\s*'2d'\s*,\s*'3d'\s*(?:,\s*'ag'\s*)?\)\s*\)",
            re.I,
        )
        updated, count = pattern.subn(
            "CHECK(production_mode IN ('2d','3d','st'))", ddl, count=1
        )
        if count != 1:
            if "production_mode" in ddl:
                raise RuntimeError("St mode migration held: unknown creators.production_mode constraint.")
            return False
        create_sql = updated.replace("CREATE TABLE creators", "CREATE TABLE creators__st_migration", 1)
        if create_sql == updated:
            raise RuntimeError("St mode migration could not identify creators table DDL.")
        columns = [row["name"] for row in db.execute("PRAGMA table_info(creators)")]
        if not columns or "creator_id" not in columns or "production_mode" not in columns:
            raise RuntimeError("St mode migration found an incomplete creators table.")
        quoted = ",".join('"' + name.replace('"', '""') + '"' for name in columns)
        indexes = db.execute(
            "SELECT sql FROM sqlite_master WHERE tbl_name='creators' AND type IN ('index','trigger') AND sql IS NOT NULL"
        ).fetchall()
        db.commit()
        db.execute("PRAGMA foreign_keys=OFF")
        try:
            db.execute("BEGIN IMMEDIATE")
            db.execute(create_sql)
            db.execute("INSERT INTO creators__st_migration (" + quoted + ") SELECT " + quoted + " FROM creators")
            db.execute("DROP TABLE creators")
            db.execute("ALTER TABLE creators__st_migration RENAME TO creators")
            for item in indexes:
                db.execute(item["sql"])
            violations = db.execute("PRAGMA foreign_key_check").fetchall()
            if violations:
                raise RuntimeError("St mode migration foreign-key check failed.")
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.execute("PRAGMA foreign_keys=ON")
    return True


# No import-time database mutation. Run a reviewed migration explicitly after backup.
