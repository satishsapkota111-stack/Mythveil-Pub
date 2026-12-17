#!/usr/bin/env python3
"""Fair process-safe FIFO locks for shared Mythveil model and production work."""
from __future__ import annotations
import fcntl, hashlib, os, sqlite3, time
from contextlib import contextmanager
from pathlib import Path

class ModelQueueLock:
    def __init__(self, resource, timeout=3600, root=None, job_id=None):
        if not isinstance(resource,str) or not resource.strip():
            raise ValueError("A queue resource name is required.")
        self.resource=resource
        self.job_id=str(job_id or '').strip()[:100] or None
        self.timeout=None if timeout is None else max(1.0,float(timeout))
        self.root=Path(root) if root is not None else Path.home()/"Mythveil"/"engine"
        self.root.mkdir(parents=True,exist_ok=True)
        self.lock_root=self.root/"model_locks"
        self.lock_root.mkdir(parents=True,exist_ok=True)
        digest=hashlib.sha256(resource.encode("utf-8")).hexdigest()[:32]
        self.lock_path=self.lock_root/(digest+".lock")
        self.db_path=self.root/"model_queue.sqlite3"
        self.ticket=None
        self.handle=None
    @staticmethod
    def _alive(pid):
        try:
            os.kill(int(pid),0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except (ValueError,OSError):
            return False
    @contextmanager
    def _connect(self):
        db=sqlite3.connect(str(self.db_path),timeout=10)
        try:
            db.execute("""CREATE TABLE IF NOT EXISTS model_queue(
              queue_id INTEGER PRIMARY KEY AUTOINCREMENT,
              resource TEXT NOT NULL, owner_pid INTEGER NOT NULL, created_at REAL NOT NULL, job_id TEXT)""")
            columns = {row[1] for row in db.execute('PRAGMA table_info(model_queue)')}
            if 'job_id' not in columns:
                db.execute('ALTER TABLE model_queue ADD COLUMN job_id TEXT')
            db.execute('CREATE INDEX IF NOT EXISTS idx_model_queue_job ON model_queue(job_id,queue_id)')
            db.execute("CREATE INDEX IF NOT EXISTS idx_model_queue_resource_order ON model_queue(resource,queue_id)")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
    def __enter__(self):
        started=time.monotonic()
        self.handle=self.lock_path.open("a+")
        with self._connect() as db:
            self.ticket=db.execute(
              "INSERT INTO model_queue(resource,owner_pid,created_at,job_id) VALUES(?,?,?,?)",
              (self.resource,os.getpid(),time.time(),self.job_id)).lastrowid
        try:
            while self.timeout is None or time.monotonic()-started<self.timeout:
                acquired=False
                with self._connect() as db:
                    db.execute("BEGIN IMMEDIATE")
                    rows=db.execute("SELECT queue_id,owner_pid FROM model_queue WHERE resource=? ORDER BY queue_id",(self.resource,)).fetchall()
                    for qid,pid in rows:
                        if not self._alive(pid):
                            db.execute("DELETE FROM model_queue WHERE queue_id=?",(qid,))
                    head=db.execute("SELECT queue_id FROM model_queue WHERE resource=? ORDER BY queue_id LIMIT 1",(self.resource,)).fetchone()
                    if head and head[0]==self.ticket:
                        try:
                            fcntl.flock(self.handle.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
                            acquired=True
                        except BlockingIOError:
                            pass
                    db.commit()
                if acquired:
                    return self
                time.sleep(0.1)
            raise TimeoutError("Timed out waiting for FIFO queue slot: "+self.resource)
        except BaseException:
            self._remove()
            if self.handle:
                self.handle.close()
                self.handle=None
            raise
    def _remove(self):
        if self.ticket is not None:
            try:
                with self._connect() as db:
                    db.execute("DELETE FROM model_queue WHERE queue_id=?",(self.ticket,))
            finally:
                self.ticket=None
    def __exit__(self,exc_type,exc,tb):
        try:
            if self.handle:
                fcntl.flock(self.handle.fileno(),fcntl.LOCK_UN)
        finally:
            self._remove()
            if self.handle:
                self.handle.close()
                self.handle=None
        return False

def queue_status_for_job(job_id, root=None):
    """Return a labelled job's live FIFO position, or None if it is not queued."""
    if not isinstance(job_id, str) or not job_id.strip():
        return None
    base = Path(root) if root is not None else Path.home()/"Mythveil"/"engine"
    db_path = base/"model_queue.sqlite3"
    if not db_path.is_file():
        return None
    db = sqlite3.connect(str(db_path), timeout=3)
    try:
        columns = {row[1] for row in db.execute("PRAGMA table_info(model_queue)")}
        if "job_id" not in columns:
            return None
        row = db.execute("SELECT queue_id,resource,owner_pid FROM model_queue WHERE job_id=? ORDER BY queue_id LIMIT 1", (job_id,)).fetchone()
        if not row:
            return None
        ticket, resource, owner_pid = row
        position = db.execute("SELECT COUNT(*) FROM model_queue WHERE resource=? AND queue_id<=?", (resource, ticket)).fetchone()[0]
    finally:
        db.close()
    digest = hashlib.sha256(resource.encode("utf-8")).hexdigest()[:32]
    lock_path = base/"model_locks"/(digest+".lock")
    active = False
    handle = lock_path.open("a+")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX|fcntl.LOCK_NB)
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except BlockingIOError:
            active = position == 1
    finally:
        handle.close()
    return {"job_id": job_id, "resource": resource, "position": int(position),
            "ahead": max(0, int(position)-1), "active": bool(active), "owner_pid": int(owner_pid)}


def model_queue_lock(resource,timeout=3600,root=None,job_id=None):
    return ModelQueueLock(resource,timeout,root,job_id)
