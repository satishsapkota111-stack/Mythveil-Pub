"""Privacy-safe telemetry and adaptive retry policy for Agnes free video capacity."""
from __future__ import annotations
import json
import os
import statistics
import tempfile
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

SEOUL = timezone(timedelta(hours=9), name="Asia/Seoul")
DEFAULT_PATH = Path.home() / ".cache" / "mythveil" / "agnes_queue_monitor.json"
MAX_EVENTS = 2000

def retry_delay(attempt: int, retry_after: float = 0.0) -> float:
    """30s, 60s, 120s... capped at 2h; honor provider Retry-After."""
    step = max(1, int(attempt))
    backoff = min(7200.0, 30.0 * (2 ** min(step - 1, 8)))
    try:
        provider_delay = max(0.0, float(retry_after or 0.0))
    except (TypeError, ValueError):
        provider_delay = 0.0
    return max(backoff, provider_delay)

def _read(path: Path) -> dict:
    if path.is_symlink():
        raise PermissionError("Agnes queue monitor file must not be a symbolic link.")
    if not path.exists():
        return {"version": 1, "events": []}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or not isinstance(value.get("events"), list):
        raise ValueError("Agnes queue monitor data is invalid.")
    return value

def record_event(outcome: str, model: str, seconds: int, request_seconds: float,
                 error_code: str = "", timestamp: float | None = None,
                 path: str | os.PathLike | None = None) -> None:
    """Store request metadata only; never prompts, credentials, or task IDs."""
    target = Path(path) if path is not None else DEFAULT_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.parent.is_symlink() or target.is_symlink():
        raise PermissionError("Agnes queue monitor path is unsafe.")
    moment = float(timestamp if timestamp is not None else time.time())
    utc = datetime.fromtimestamp(moment, timezone.utc)
    local = utc.astimezone(SEOUL)
    data = _read(target)
    events = data["events"]
    events.append({
        "ts": round(moment, 3), "utc": utc.isoformat(timespec="seconds"),
        "seoul_hour": local.hour, "weekday": local.weekday(),
        "outcome": str(outcome)[:32], "model": str(model)[:80],
        "seconds": max(0, int(seconds)),
        "request_seconds": round(max(0.0, float(request_seconds)), 3),
        "error_code": str(error_code)[:80],
    })
    data["version"] = 1
    data["events"] = events[-MAX_EVENTS:]
    fd, temp_name = tempfile.mkstemp(prefix=target.name + ".", suffix=".tmp", dir=str(target.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, target)
        os.chmod(target, 0o600)
    finally:
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass

def report(path: str | os.PathLike | None = None, now: float | None = None) -> dict:
    """Rank observed Seoul-time admission windows; never claim a live queue length."""
    target = Path(path) if path is not None else DEFAULT_PATH
    data = _read(target)
    current = float(now if now is not None else time.time())
    recent = [e for e in data["events"] if current - float(e.get("ts", 0)) <= 7 * 86400]
    by_hour = {}
    for event in recent:
        bucket = by_hour.setdefault(int(event.get("seoul_hour", 0)), {"attempts": 0, "accepted": 0, "queue_full": 0})
        bucket["attempts"] += 1
        if event.get("outcome") == "accepted":
            bucket["accepted"] += 1
        elif event.get("outcome") == "queue_full":
            bucket["queue_full"] += 1
    ranked = []
    for hour, bucket in by_hour.items():
        if bucket["attempts"] >= 3:
            ranked.append({"hour": hour, **bucket, "acceptance_rate": round(bucket["accepted"] / bucket["attempts"], 3)})
    ranked.sort(key=lambda x: (x["acceptance_rate"], x["attempts"]), reverse=True)
    last24 = [e for e in recent if current - float(e.get("ts", 0)) <= 86400]
    latencies = [float(e.get("request_seconds", 0)) for e in last24 if e.get("outcome") == "accepted"]
    return {
        "timezone": "Asia/Seoul", "events_total": len(data["events"]),
        "events_last_7d": len(recent), "attempts_last_24h": len(last24),
        "accepted_last_24h": sum(e.get("outcome") == "accepted" for e in last24),
        "queue_full_last_24h": sum(e.get("outcome") == "queue_full" for e in last24),
        "median_accept_response_seconds": round(statistics.median(latencies), 2) if latencies else None,
        "best_observed_hours": ranked[:5], "minimum_samples_per_hour": 3,
        "queue_length_available": False,
        "note": "Historical admission outcomes only; not a live queue-length or availability feed.",
    }

if __name__ == "__main__":
    print(json.dumps(report(), ensure_ascii=False, indent=2))
