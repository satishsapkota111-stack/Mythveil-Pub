"""Bounded, read-only structural evidence for Jarvis operations AI diagnosis.

Only source structure is exposed: paths, hashes, imports, symbol names/signatures
and JSON key names. Source lines, literals, logs, secrets and job contents are
never included.
"""
import ast
import hashlib
import json
from pathlib import Path

SAFE_ROOTS = {"multibot", "creator", "engine", "admin", "tools"}
DENIED = {
    ".git", "__pycache__", "secrets", "credentials", "tokens", "private",
    "jobs", "trash", "storage", "videos", "uploads", "downloads", "backups",
    "inbox", "drafts", "received", "models", "audio", "logs", "runtime",
    "data", "state",
}
MAX_FILES = 8
MAX_SYMBOLS = 24
MAX_IMPORTS = 24
MAX_CALLS = 32
MAX_JSON_KEYS = 32
MAX_FILE_BYTES = 256 * 1024
MAX_SCAN_COMPONENTS = 64
MAX_SCAN_FILE_BYTES = 128 * 1024
MAX_SCAN_TOTAL_BYTES = 2 * 1024 * 1024


def _safe_relative(value):
    candidate = Path(str(value or ""))
    if candidate.is_absolute() or not candidate.parts or ".." in candidate.parts:
        return None
    if candidate.parts[0] not in SAFE_ROOTS:
        return None
    if any(part.lower() in DENIED for part in candidate.parts):
        return None
    if candidate.suffix not in {".py", ".json", ".toml"}:
        return None
    return candidate


def _python_shape(raw):
    try:
        tree = ast.parse(raw.decode("utf-8"))
    except (UnicodeDecodeError, SyntaxError, ValueError):
        return {"parse_status": "unavailable", "symbols": [], "imports": []}
    symbols, imports, calls = [], [], []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if len(symbols) < MAX_SYMBOLS:
                if isinstance(node, ast.ClassDef):
                    signature = "class " + node.name
                else:
                    args = [arg.arg for arg in node.args.posonlyargs + node.args.args]
                    if node.args.vararg:
                        args.append("*" + node.args.vararg.arg)
                    args.extend(arg.arg for arg in node.args.kwonlyargs)
                    if node.args.kwarg:
                        args.append("**" + node.args.kwarg.arg)
                    signature = ("async " if isinstance(node, ast.AsyncFunctionDef) else "")
                    signature += "def " + node.name + "(" + ",".join(args[:16]) + ")"
                symbols.append(signature[:220])
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            if len(imports) < MAX_IMPORTS:
                if isinstance(node, ast.Import):
                    name = ",".join(alias.name for alias in node.names[:4])
                else:
                    name = "." * node.level + (node.module or "")
                if name:
                    imports.append(name[:160])
    def call_name(node):
        if isinstance(node, ast.Name):
            return node.id
        if isinstance(node, ast.Attribute):
            parent = call_name(node.value)
            return (parent + "." + node.attr) if parent else node.attr
        return ""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and len(calls) < MAX_CALLS:
            name = call_name(node.func)
            if name:
                calls.append(name[:180])
    return {
        "parse_status": "ok", "symbols": symbols,
        "imports": imports, "calls": sorted(set(calls))[:MAX_CALLS],
    }


def _json_shape(raw):
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return {"parse_status": "unavailable", "keys": []}
    keys, pending, cursor = [], [payload], 0
    while cursor < len(pending) and len(keys) < MAX_JSON_KEYS:
        item = pending[cursor]
        cursor += 1
        if isinstance(item, dict):
            for key, value in item.items():
                if isinstance(key, str):
                    keys.append(key[:100])
                if isinstance(value, (dict, list)) and len(pending) < 64:
                    pending.append(value)
                if len(keys) >= MAX_JSON_KEYS:
                    break
        elif isinstance(item, list) and len(pending) < 64:
            pending.extend(
                value for value in item[:min(16, 64 - len(pending))]
                if isinstance(value, (dict, list))
            )
    return {"parse_status": "ok", "keys": sorted(set(keys))[:MAX_JSON_KEYS]}


def _module_name(path):
    parts = list(path.with_suffix("").parts)
    if parts and parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


def _imported_module_names(raw, source_path):
    try:
        tree = ast.parse(raw.decode("utf-8"))
    except (UnicodeDecodeError, SyntaxError, ValueError):
        return set()
    source_module = _module_name(source_path)
    package_parts = (
        source_module.split(".") if source_path.name == "__init__.py"
        else source_module.split(".")[:-1]
    )
    imports = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names if alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                remove = node.level - 1
                if remove > len(package_parts):
                    continue
                base_parts = package_parts[:len(package_parts) - remove]
            else:
                base_parts = []
            if node.module:
                base_parts.extend(node.module.split("."))
            base = ".".join(base_parts)
            if base:
                imports.add(base)
            for alias in node.names:
                if alias.name != "*":
                    imported = ".".join(base_parts + [alias.name])
                    if imported:
                        imports.add(imported)
    return imports


def _module_is_imported(imports, target_path, allow_short_name):
    targets = {_module_name(target_path)}
    if allow_short_name:
        targets.add(target_path.stem)
    return any(
        imported == target or imported.startswith(target + ".")
        for imported in imports for target in targets if target
    )


def _imports_component(raw, candidate, primary, allow_short_name):
    return _module_is_imported(
        _imported_module_names(raw, candidate), primary, allow_short_name
    )


def _read_safe(root, relative, max_bytes):
    target = root / relative
    try:
        parts = [root]
        for part in relative.parts:
            parts.append(parts[-1] / part)
        if any(part.is_symlink() for part in parts[1:]) or not target.is_file():
            return None
        resolved = target.resolve()
        if root not in resolved.parents:
            return None
        size = resolved.stat().st_size
        if size > max_bytes:
            return None
        raw = target.read_bytes()
        return raw if len(raw) <= max_bytes else None
    except OSError:
        return None


def build_evidence_bundle(root, component_path, related_paths=()):
    """Return bounded primary, same-directory contract and registered-importer evidence."""
    root = Path(root).resolve()
    primary = _safe_relative(component_path)
    if primary is None:
        return {
            "schema_version": 1, "evidence_scope": "static_structure_only",
            "status": "blocked_unsafe_component_path", "files": [],
        }
    primary_raw = _read_safe(root, primary, MAX_FILE_BYTES)
    if primary_raw is None:
        return {
            "schema_version": 1, "evidence_scope": "static_structure_only",
            "status": "primary_component_unavailable", "files": [],
        }

    paths = []
    for raw_path in sorted(set(str(item) for item in related_paths))[:MAX_SCAN_COMPONENTS]:
        candidate = _safe_relative(raw_path)
        if candidate is not None and candidate != primary:
            paths.append(candidate)

    stem_counts = {}
    for candidate in [primary] + paths:
        if candidate.suffix == ".py":
            stem_counts[candidate.stem] = stem_counts.get(candidate.stem, 0) + 1
    allow_short_name = stem_counts.get(primary.stem, 0) == 1

    primary_imports = _imported_module_names(primary_raw, primary)
    siblings, dependencies, callers = [], [], []
    scanned_files = 0
    scanned_bytes = 0
    for candidate in paths:
        if candidate.parent == primary.parent:
            siblings.append((candidate, "same_directory_contract_or_sibling", None))
            continue
        if primary.suffix != ".py" or candidate.suffix != ".py":
            continue
        if scanned_files >= MAX_SCAN_COMPONENTS:
            break
        raw = _read_safe(root, candidate, MAX_SCAN_FILE_BYTES)
        if raw is None:
            continue
        if scanned_bytes + len(raw) > MAX_SCAN_TOTAL_BYTES:
            break
        scanned_files += 1
        scanned_bytes += len(raw)
        candidate_imports = _imported_module_names(raw, candidate)
        candidate_short_unique = stem_counts.get(candidate.stem, 0) == 1
        is_dependency = _module_is_imported(
            primary_imports, candidate, candidate_short_unique
        )
        is_caller = _module_is_imported(
            candidate_imports, primary, allow_short_name
        )
        if is_dependency and is_caller:
            dependencies.append((candidate, "registered_dependency_and_importer", raw))
        elif is_dependency:
            dependencies.append((candidate, "registered_dependency", raw))
        elif is_caller:
            callers.append((candidate, "registered_static_importer", raw))

    selected = [(primary, "primary_component", primary_raw)]
    selected_keys = {primary}
    for group, cap in ((siblings, 3), (dependencies, 2), (callers, 2)):
        for item in group[:cap]:
            if len(selected) >= MAX_FILES:
                break
            if item[0] not in selected_keys:
                selected.append(item)
                selected_keys.add(item[0])
    if len(selected) < MAX_FILES:
        for group in (siblings, dependencies, callers):
            for item in group:
                if len(selected) >= MAX_FILES:
                    break
                if item[0] not in selected_keys:
                    selected.append(item)
                    selected_keys.add(item[0])

    files = []
    for rel, relationship, cached_raw in selected:
        raw = cached_raw if cached_raw is not None else _read_safe(root, rel, MAX_FILE_BYTES)
        if raw is None:
            if relationship == "primary_component":
                return {
                    "schema_version": 1, "evidence_scope": "static_structure_only",
                    "status": "primary_component_unavailable", "files": [],
                }
            continue
        item = {
            "path": rel.as_posix(),
            "relationship": relationship,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "size_bytes": len(raw),
        }
        if rel.suffix == ".py":
            item.update(_python_shape(raw))
        elif rel.suffix == ".json":
            item.update(_json_shape(raw))
        else:
            item["parse_status"] = "hash_only"
        files.append(item)
    return {
        "schema_version": 1,
        "evidence_scope": "static_structure_only",
        "status": "collected" if files else "no_readable_registered_source",
        "limits": {
            "max_files": MAX_FILES,
            "max_file_bytes": MAX_FILE_BYTES,
            "max_registered_scan_components": MAX_SCAN_COMPONENTS,
            "max_scan_file_bytes": MAX_SCAN_FILE_BYTES,
            "max_scan_total_bytes": MAX_SCAN_TOTAL_BYTES,
            "source_lines_included": False,
            "string_literals_included": False,
            "runtime_data_included": False,
        },
        "files": files,
    }
