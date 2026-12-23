"""Privacy-preserving, deterministic context preparation for Jarvis.

This first-stage optimizer is deliberately conservative: it removes duplicate
records and bounds diagnostic excerpts while protecting explicitly marked
critical material. It has no network client, API-key handling, or proxy.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any


def compact_records(records: list[Any], *, max_records: int = 200,
                    max_record_chars: int = 4000) -> dict[str, Any]:
    if not isinstance(records, list):
        raise TypeError("records must be a list")
    max_records = max(1, min(int(max_records), 2000))
    max_record_chars = max(128, min(int(max_record_chars), 20000))
    seen: set[str] = set()
    kept: list[Any] = []
    duplicates = 0
    truncated = 0
    for record in records:
        encoded = json.dumps(record, sort_keys=True, ensure_ascii=False, default=str)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        if digest in seen:
            duplicates += 1
            continue
        seen.add(digest)
        if isinstance(record, str) and len(record) > max_record_chars:
            record = record[:max_record_chars] + " …[bounded]"
            truncated += 1
        if len(kept) < max_records:
            kept.append(record)
        else:
            truncated += 1
    return {
        "records": kept,
        "input_count": len(records),
        "output_count": len(kept),
        "duplicates_removed": duplicates,
        "bounded_or_omitted": truncated,
    }


def optimize_context(context: dict[str, Any], *, max_records: int = 200,
                     max_record_chars: int = 4000) -> dict[str, Any]:
    if not isinstance(context, dict):
        raise TypeError("context must be an object")
    protected = context.get("critical", [])
    ordinary = context.get("records", [])
    if not isinstance(protected, list) or not isinstance(ordinary, list):
        raise ValueError("critical and records must be lists")
    # Critical content is preserved exactly and excluded from ordinary truncation.
    result = compact_records(ordinary, max_records=max_records,
                             max_record_chars=max_record_chars)
    result["critical"] = protected
    result["critical_count"] = len(protected)
    return result
