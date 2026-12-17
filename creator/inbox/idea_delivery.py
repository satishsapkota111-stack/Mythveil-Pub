"""Compatibility import for the canonical engine idea-delivery implementation.

Keep this module because Creator's legacy import path is stable; all behavior
lives in engine.idea_delivery so the two copies cannot drift.
"""
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from engine.idea_delivery import (
    _key,
    _path,
    create_batch,
    get_idea,
    load_batch,
    mark_delivered,
    pending_batches,
    save_batch,
)

__all__ = [
    "create_batch",
    "get_idea",
    "load_batch",
    "mark_delivered",
    "pending_batches",
    "save_batch",
]
