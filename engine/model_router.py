"""Stage-aware model discovery and failover for Mythveil writers.

Explicit stage/generic model lists take priority. For script writing, discover
additional text-generation models from authenticated Groq and Gemini catalogues,
then try a bounded rotating pool. Discovery is cached; failures retain legacy.
"""
from __future__ import annotations
import json
import os
import re
import threading
import time
import urllib.parse
import urllib.request

_lock = threading.Lock()
_offsets = {}
_provider_offsets = {}
_discovery_cache = {}
_CACHE_SECONDS = 900

def _stage(task_name):
    value = re.sub(r"[^A-Z0-9]+", "_", str(task_name).upper()).strip("_")
    if any(token in value for token in ("TREND", "IDEA", "DISCOVERY")):
        return "IDEAS"
    if "SCRIPT" in value or "STORY" in value:
        return "SCRIPT"
    if any(token in value for token in ("REPAIR", "VALIDAT")):
        return "REPAIR"
    return "GENERAL"

def _eligible_text_model(provider, model, stage):
    """Reject non-text, deprecated, and Guardian-reserved models before routing."""
    lowered = str(model or "").strip().casefold()
    if not lowered or "qwen" in lowered:
        return False
    if provider == "groq":
        excluded = (
            "whisper", "embedding", "embed-", "guard", "tts", "speech",
            "transcribe", "audio", "playai", "orpheus",
        )
    elif provider == "gemini":
        excluded = (
            "embedding", "aqa", "tts", "image", "veo", "robotics",
            "audio", "live", "gemini-2.5", "customtools",
        )
    else:
        return False
    return not any(token in lowered for token in excluded)


def _configured_models(provider, stage):
    prefix = "MYTHVEIL_" + stage + "_" + provider.upper() + "_MODELS"
    generic = "MYTHVEIL_" + provider.upper() + "_MODELS"
    legacy = "MYTHVEIL_" + provider.upper() + "_MODEL"
    raw = os.environ.get(prefix) or os.environ.get(generic) or ""
    values = []
    for item in raw.split(","):
        model = item.strip()
        if _eligible_text_model(provider, model, stage) and model not in values:
            values.append(model)
    fallback = os.environ.get(legacy, "").strip()
    if fallback and _eligible_text_model(provider, fallback, stage) and fallback not in values:
        values.insert(0, fallback)
    if not values:
        safe_default = "openai/gpt-oss-120b" if provider == "groq" else "gemini-3.5-flash-lite"
        if _eligible_text_model(provider, safe_default, stage):
            values.append(safe_default)
    return values
def _get_secret(provider):
    try:
        from config.credentials import get_secret
        return str(get_secret(provider) or "").strip()
    except Exception:
        return ""

def _get_json(url, headers, timeout=8):
    request = urllib.request.Request(url, headers=headers, method="GET")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        value = json.loads(response.read().decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("Model catalogue returned a non-object response.")
    return value

def _discover_models(provider):
    """Return models advertising ordinary text-generation support."""
    now = time.monotonic()
    with _lock:
        cached = _discovery_cache.get(provider)
        if cached and now - cached[0] < _CACHE_SECONDS:
            return list(cached[1])
    key = _get_secret(provider)
    if not key:
        return []
    found = []
    try:
        if provider == "groq":
            data = _get_json(
                "https://api.groq.com/openai/v1/models",
                {"Authorization": "Bearer " + key, "User-Agent": "Mythveil/1.0"},
            )
            for row in data.get("data") or []:
                if not isinstance(row, dict) or row.get("active") is False:
                    continue
                model = str(row.get("id") or "").strip()
                lowered = model.casefold()
                if not _eligible_text_model("groq", model, "SCRIPT"):
                    continue
                output_limit = row.get("max_completion_tokens")
                if output_limit is not None:
                    try:
                        if int(output_limit) < 4096:
                            continue
                    except (TypeError, ValueError):
                        continue
                found.append(model)
        elif provider == "gemini":
            page = ""
            for _ in range(4):
                url = "https://generativelanguage.googleapis.com/v1beta/models"
                if page:
                    url += "?pageToken=" + urllib.parse.quote(page, safe="")
                data = _get_json(
                    url,
                    {
                        "User-Agent": "Mythveil/1.0",
                        "x-goog-api-key": key,
                    },
                )
                for row in data.get("models") or []:
                    if not isinstance(row, dict):
                        continue
                    methods = row.get("supportedGenerationMethods") or []
                    name = str(row.get("name") or "").strip()
                    model = name.removeprefix("models/")
                    lowered = model.casefold()
                    if "generateContent" not in methods or not lowered.startswith("gemini"):
                        continue
                    if not _eligible_text_model("gemini", model, "SCRIPT"):
                        continue
                    output_limit = row.get("outputTokenLimit")
                    if output_limit is not None:
                        try:
                            if int(output_limit) < 4096:
                                continue
                        except (TypeError, ValueError):
                            continue
                    if model:
                        found.append(model)
                page = str(data.get("nextPageToken") or "")
                if not page:
                    break
        else:
            return []
    except Exception:
        # A catalogue outage must not block the configured writer.
        found = []
    unique = list(dict.fromkeys(found))
    if unique:
        with _lock:
            _discovery_cache[provider] = (time.monotonic(), unique)
    return unique

def _models(provider, stage):
    values = _configured_models(provider, stage)
    discover = (
        stage == "SCRIPT"
        and os.environ.get("MYTHVEIL_SCRIPT_DISCOVER_MODELS", "1").strip().casefold()
        not in {"0", "false", "no", "off"}
    )
    if discover:
        for model in _discover_models(provider):
            if model not in values:
                values.append(model)
    setting = "MYTHVEIL_SCRIPT_MODELS_PER_PROVIDER" if stage == "SCRIPT" else "MYTHVEIL_MODELS_PER_PROVIDER"
    default = "3"
    try:
        limit = int(os.environ.get(setting, default))
    except (TypeError, ValueError):
        limit = int(default)
    if stage == "SCRIPT":
        # Zero used to mean unlimited. Treat it as the safe default and cap
        # explicit overrides so one job cannot fan out across dozens of models.
        limit = 3 if limit <= 0 else min(limit, 4)
    if limit > 0:
        values = values[:limit]
    return values

def expand_candidates(task_name, functions):
    """Expand and interleave all eligible Gemini/Groq candidates fairly."""
    stage = _stage(task_name)
    pools = []
    pool_rotatable = []
    for function in functions:
        name = getattr(function, "__name__", "")
        provider = "groq" if name in {"_groq", "_groq_script"} else (
            "gemini" if name == "_gemini" else ""
        )
        if not provider:
            # Custom callbacks are already ordered by their caller. Do not
            # rotate them as if they were interchangeable cloud providers.
            pools.append([function])
            pool_rotatable.append(False)
            continue
        models = _models(provider, stage)
        if not models:
            pools.append([function])
            pool_rotatable.append(True)
            continue
        with _lock:
            key = (stage, provider)
            offset = _offsets.get(key, 0) % len(models)
            _offsets[key] = offset + 1
        ordered = models[offset:] + models[:offset]
        candidates = []
        for model in ordered:
            def invoke(prompt, _fn=function, _model=model, **kwargs):
                kwargs["model_id"] = _model
                return _fn(prompt, **kwargs)
            invoke.__name__ = name
            invoke._mythveil_model_id = model
            invoke._mythveil_provider = provider.upper()
            candidates.append(invoke)
        pools.append(candidates)
        pool_rotatable.append(True)
    if not pools:
        return []
    # Rotate only when every pool is a recognized Gemini/Groq provider.
    # Mixed/custom callback lists preserve the caller's explicit ordering.
    if len(pools) > 1 and all(pool_rotatable) and stage != "IDEAS":
        # Trends persists its own validated provider rotation. Respect that
        # explicit primary order instead of applying a second global rotation.
        with _lock:
            rotation_key = (stage, "provider-order")
            first = _provider_offsets.get(rotation_key, 0) % len(pools)
            _provider_offsets[rotation_key] = first + 1
        pools = pools[first:] + pools[:first]
    result = []
    for index in range(max(len(pool) for pool in pools)):
        for pool in pools:
            if index < len(pool):
                result.append(pool[index])
    return result
