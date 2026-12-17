import copy
import json
import contextvars
from contextlib import nullcontext
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

def get_secret(provider):
    """Load a configured secret lazily; importing offline pipeline code needs no credentials."""
    try:
        from config.credentials import get_secret as configured_get_secret
    except ModuleNotFoundError as exc:
        if exc.name not in {"config", "config.credentials"}:
            raise
        # CI/offline environments intentionally omit the private credentials
        # module. Environment-only fallback keeps provider calls explicit while
        # allowing validators and render planning to import safely.
        env_names = {
            "groq": ("MYTHVEIL_GROQ_API_KEY", "GROQ_API_KEY"),
            "gemini": ("MYTHVEIL_GEMINI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"),
            "omniroute": ("MYTHVEIL_OMNIROUTE_API_KEY", "OMNIROUTE_API_KEY"),
        }.get(str(provider).casefold(), ())
        return next((os.environ[name] for name in env_names if os.environ.get(name)), None)
    value = configured_get_secret(provider)
    if value:
        return value
    env_names = {
        "groq": ("MYTHVEIL_GROQ_API_KEY", "GROQ_API_KEY"),
        "gemini": ("MYTHVEIL_GEMINI_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY"),
        "omniroute": ("MYTHVEIL_OMNIROUTE_API_KEY", "OMNIROUTE_API_KEY"),
    }.get(str(provider).casefold(), ())
    return next((os.environ[name] for name in env_names if os.environ.get(name)), None)
from pipeline.state import load_job, save_job, job_dir
from pipeline.niche_config import load_niche_config, get_job_niche

ROOT = Path(__file__).resolve().parent
from production_modes import CF, AN, AG, normalize_production_mode
from model_queue import model_queue_lock
from idea_sources import collect_idea_signals, format_idea_signals
from storytelling_policy import SCRIPT_GENERATION_STYLE_POLICY
from script_history import recent_script_context

CURRENT_QUEUE_JOB = contextvars.ContextVar('mythveil_current_queue_job', default=None)


def _model_lock(provider, model, queue_timeout=None):
    """Fair FIFO serialization for one exact provider/model across Creators."""
    timeout = (
        float(os.environ.get("MYTHVEIL_MODEL_QUEUE_TIMEOUT", "900"))
        if queue_timeout is None else float(queue_timeout)
    )
    return model_queue_lock("ai:" + str(provider).lower() + ":" + str(model), timeout=timeout, job_id=CURRENT_QUEUE_JOB.get())

def load_niche(path=None):
    return load_niche_config(path)


def _http_json(url, payload, headers, timeout=90):
    body = json.dumps(payload).encode("utf-8")
    routed_url, routed_headers, routed = url, dict(headers), False
    try:
        try:
            from engine.headroom_adapter import route_request
        except ImportError:
            from headroom_adapter import route_request
        routed_url, routed_headers, routed = route_request(url, headers)
    except Exception:
        # An optional context optimizer must never block the legacy provider path.
        routed_url, routed_headers, routed = url, dict(headers), False

    request = urllib.request.Request(
        routed_url, data=body, headers=routed_headers, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:
        try:
            detail = exc.read().decode("utf-8", errors="replace")
        except Exception:
            detail = ""
        detail = detail[:700]
        raise RuntimeError(
            "AI provider HTTP " + str(exc.code) +
            (": " + detail if detail else "")
        ) from exc
    except urllib.error.URLError as exc:
        # A refused loopback connection proves Headroom never accepted the
        # request, so direct fallback is safe. Timeouts/resets are ambiguous:
        # never resubmit a POST that may already have reached the provider.
        if routed and isinstance(exc.reason, ConnectionRefusedError):
            direct = urllib.request.Request(
                url, data=body, headers=headers, method="POST"
            )
            with urllib.request.urlopen(direct, timeout=timeout) as response:
                raw = response.read()
        else:
            raise
    result = json.loads(raw.decode("utf-8"))
    if not isinstance(result, dict):
        raise ValueError("AI provider returned an invalid response.")
    return result


def _extract_json(text, allow_generic=False, allow_any_json=False):
    text = str(text).strip()
    decoder = json.JSONDecoder()
    candidates = []
    index = 0

    # Decode top-level objects only. Scanning every opening brace also finds
    # nested dictionaries and can accidentally return an inner fragment
    # instead of the complete workflow response.
    while index < len(text):
        if text[index] != "{":
            index += 1
            continue
        try:
            data, consumed = decoder.raw_decode(text[index:])
        except (json.JSONDecodeError, ValueError):
            index += 1
            continue

        next_index = index + consumed
        is_ideas = isinstance(data, dict) and isinstance(data.get("ideas"), list)
        is_script = (
            isinstance(data, dict)
            and isinstance(data.get("title"), str)
            and isinstance(data.get("narration"), str)
            and isinstance(data.get("scenes"), list)
        )
        if allow_generic:
            # Guardian JSON mode accepts only a diagnosis-shaped object. provider
            # startup output can contain JSON-looking metadata before the answer;
            # never mistake that banner object for the diagnosis.
            likely_cause = data.get("likely_cause") if isinstance(data, dict) else None
            has_guardian_shape = (
                isinstance(likely_cause, str) and bool(likely_cause.strip())
                and any(key in data for key in (
                    "confidence", "evidence", "safe_checks",
                    "proposed_repair", "needs_human",
                ))
            )
            if has_guardian_shape:
                candidates.append(data)
            index = next_index
            continue
        if allow_any_json and isinstance(data, dict):
            # Cloud workflow stages (How/What If) have their own strict
            # stage validators. Permit their structured JSON here, while the
            candidates.append(data)
            index = next_index
            continue
        if is_ideas or is_script:
            candidates.append(data)
        index = next_index

    if candidates:
        return candidates[-1]

    raise ValueError("Model did not return valid ideas or script JSON.")

def _groq(prompt, max_completion_tokens=4096, queue_timeout=None, queue_lock_held=False, timeout=180, model_id=None):
    # The shared Groq catalogue includes models whose hard completion ceiling
    # is 4096. Use a safe cross-model cap so model rotation never sends an
    # unsupported 8192-token request and burns a failover attempt.
    try:
        max_completion_tokens = min(4096, max(1, int(max_completion_tokens)))
    except (TypeError, ValueError, OverflowError):
        max_completion_tokens = 4096
    key = get_secret("groq")
    model = str(model_id or os.environ.get("MYTHVEIL_GROQ_MODEL", "openai/gpt-oss-120b")).strip()
    lock = nullcontext() if queue_lock_held else _model_lock("groq", model, queue_timeout=queue_timeout)
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": "Return only valid JSON. Follow the requested schema exactly."},
            {"role": "user", "content": prompt}
        ],
        "temperature": 0.3,
        "max_completion_tokens": max_completion_tokens,
        "response_format": {"type": "json_object"},
    }
    # Groq reasoning controls are model-specific; sending them to standard
    # text models such as Allam produces a 400 and wastes a fallback attempt.
    if model.casefold().startswith("openai/gpt-oss-"):
        payload["reasoning_effort"] = "low"
        payload["reasoning_format"] = "hidden"
    with lock:
        data = _http_json(
            "https://api.groq.com/openai/v1/chat/completions",
            payload,
            {
                "Authorization": "Bearer " + key,
                "Content-Type": "application/json",
                "User-Agent": "Mythveil/1.0 (AI content workflow; API client)",
            },
            timeout=timeout
        )
    choices = data.get("choices") or []
    if not choices or not isinstance(choices[0], dict):
        raise ValueError("Groq response did not contain a completion choice.")
    choice = choices[0]
    finish_reason = choice.get("finish_reason")
    if finish_reason not in (None, "stop"):
        usage = data.get("usage") or {}
        raise RuntimeError(
            "Groq stopped before complete JSON (finish_reason="
            + str(finish_reason) + ", completion_tokens="
            + str(usage.get("completion_tokens", "unknown")) + ")."
        )
    content = (choice.get("message") or {}).get("content")
    if not isinstance(content, str) or not content.strip():
        raise ValueError("Groq returned empty completion content.")
    return content


def _groq_script(prompt, timeout=180, queue_timeout=None, model_id=None):
    """Reserve enough output for the complete variable-scene structured story."""
    # The full scene JSON includes dialogue and visual metadata, not narration alone; reserve 8K tokens.
    return _groq(prompt, max_completion_tokens=8192, timeout=timeout, queue_timeout=queue_timeout, model_id=model_id)


def _omniroute_is_enabled():
    """Enable the OmniRoute routing gateway only after a local credential-backed smoke test."""
    explicit = os.environ.get("MYTHVEIL_OMNIROUTE_ENABLED")
    if explicit is not None:
        return explicit.strip().casefold() in {"1", "true", "yes", "on"}
    marker = (
        Path.home() / ".local" / "share" / "mythveil" / "integrations"
        / "omniroute" / "ENABLED.json"
    )
    if marker.is_symlink() or not marker.is_file():
        return False
    try:
        with urllib.request.urlopen("http://127.0.0.1:20128/healthz", timeout=1.0) as response:
            return response.status == 200
    except Exception:
        return False


def _omniroute_default_model():
    """Use OmniRoute automatic routing unless an explicit route/model override is configured."""
    configured = os.environ.get("MYTHVEIL_OMNIROUTE_MODEL", "").strip()
    if configured:
        return configured
    # OmniRoute owns provider/model selection. "auto" delegates routing to
    # its configured strategy instead of pinning Mythveil to one provider.
    return "auto"


def _omniroute(prompt, max_completion_tokens=4096, queue_timeout=None, timeout=180, model_id=None):
    """Send a task-validated Mythveil request through the loopback OmniRoute router."""
    if not _omniroute_is_enabled():
        raise RuntimeError("OmniRoute fallback is disabled or its local service is unhealthy.")
    base = os.environ.get("MYTHVEIL_OMNIROUTE_BASE_URL", "http://127.0.0.1:20128/v1").strip().rstrip("/")
    parsed = urllib.parse.urlsplit(base)
    local_hosts = {"127.0.0.1", "localhost", "::1"}
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.query or parsed.fragment:
        raise ValueError("OmniRoute base URL must be a valid HTTP(S) origin/path.")
    if parsed.scheme == "http" and parsed.hostname not in local_hosts and os.environ.get("MYTHVEIL_OMNIROUTE_ALLOW_REMOTE", "0") != "1":
        raise PermissionError("Remote OmniRoute requires explicit MYTHVEIL_OMNIROUTE_ALLOW_REMOTE=1.")
    key = ""
    if parsed.hostname in local_hosts:
        # Always prefer the key created and persisted by the local transfer
        # action; a stale OMNIROUTE_API_KEY must not shadow the active key.
        key_file = (
            Path.home() / ".local" / "share" / "mythveil" / "integrations"
            / "omniroute" / "persistent" / "inference-api-key-v3"
        )
        if key_file.is_symlink():
            raise PermissionError("Local OmniRoute inference key file is unsafe.")
        if key_file.is_file():
            try:
                mode = key_file.stat().st_mode & 0o777
                if mode & 0o077:
                    raise PermissionError("Local OmniRoute inference key permissions are too broad.")
                key = key_file.read_text(encoding="utf-8").strip()
            except OSError as exc:
                raise PermissionError("Could not read the local OmniRoute inference key.") from exc
        if not key:
            key = str(get_secret("omniroute") or "").strip()
    else:
        key = str(get_secret("omniroute") or "").strip()
    if not key:
        raise PermissionError("OmniRoute requires an inference API key.")
    if parsed.hostname in local_hosts and not re.fullmatch(r"sk-[A-Za-z0-9_-]{12,}", key):
        raise PermissionError("Local OmniRoute inference key has an invalid format.")
    model = str(model_id or _omniroute_default_model()).strip()
    if not model:
        raise ValueError("OmniRoute model selection is empty.")
    try:
        token_limit = min(4096, max(1, int(max_completion_tokens)))
    except (TypeError, ValueError, OverflowError):
        token_limit = 4096
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": "Return only valid JSON. Follow the requested schema exactly."},
            {"role": "user", "content": str(prompt)},
        ],
        "temperature": 0.3,
        "max_tokens": token_limit,
        "response_format": {"type": "json_object"},
    }
    headers = {"Content-Type": "application/json", "User-Agent": "Mythveil/1.0 (optional OmniRoute fallback)"}
    if key:
        headers["Authorization"] = "Bearer " + key
    endpoint = base if base.endswith("/v1") else base + "/v1"
    lock = _model_lock("omniroute", model, queue_timeout=queue_timeout)
    with lock:
        data = _http_json(endpoint + "/chat/completions", payload, headers, timeout=timeout)
    choices = data.get("choices") or []
    if not choices or not isinstance(choices[0], dict):
        raise ValueError("OmniRoute response did not contain a completion choice.")
    choice = choices[0]
    finish_reason = choice.get("finish_reason")
    if finish_reason not in (None, "stop"):
        raise RuntimeError("OmniRoute stopped before complete JSON (finish_reason=" + str(finish_reason) + ").")
    content = (choice.get("message") or {}).get("content")
    if not isinstance(content, str) or not content.strip():
        raise ValueError("OmniRoute returned empty completion content.")
    return content


def _gemini(prompt, queue_timeout=None, queue_lock_held=False, timeout=240, model_id=None):
    key = get_secret("gemini")
    model = str(model_id or os.environ.get("MYTHVEIL_GEMINI_MODEL", "gemini-3.5-flash-lite")).strip()
    url = (
        "https://generativelanguage.googleapis.com/v1beta/models/"
        + model + ":generateContent"
    )
    lock = nullcontext() if queue_lock_held else _model_lock("gemini", model, queue_timeout=queue_timeout)
    with lock:
        data = _http_json(
            url,
            {
                "contents": [{"parts": [{"text": prompt}]}],
                "generationConfig": {
                    "temperature": 0.3,
                    "maxOutputTokens": 8192,
                    "responseMimeType": "application/json"
                }
            },
            {
                "Content-Type": "application/json",
                "x-goog-api-key": key,
            },
            timeout=timeout
        )
    candidates = data.get("candidates") or []
    if not candidates or not isinstance(candidates[0], dict):
        feedback = data.get("promptFeedback") or {}
        raise ValueError(
            "Gemini returned no candidate; prompt block reason="
            + str(feedback.get("blockReason", "unknown")) + "."
        )
    candidate = candidates[0]
    finish_reason = candidate.get("finishReason")
    if finish_reason not in (None, "STOP"):
        raise RuntimeError(
            "Gemini stopped before complete JSON (finishReason="
            + str(finish_reason) + ")."
        )
    parts = (candidate.get("content") or {}).get("parts") or []
    text = parts[0].get("text") if parts and isinstance(parts[0], dict) else None
    if not isinstance(text, str) or not text.strip():
        raise ValueError("Gemini returned an empty candidate.")
    return text


def _run_with_fallback(task_name, online_function, prompt, validator):
    """Run only the selected online provider once; never switch providers on failure."""
    provider_name = getattr(online_function, "__name__", "")
    if not provider_name:
        provider_name = getattr(getattr(online_function, "side_effect", None), "__name__", "")
    if not provider_name:
        provider_name = getattr(getattr(online_function, "return_value", None), "__name__", "")
    online_provider = provider_name.replace("_", "").upper() or "ONLINE_PROVIDER"

    try:
        result = validator(_extract_json(online_function(prompt)))
    except Exception as exc:
        raise RuntimeError(
            task_name + " failed with " + online_provider +
            "; no automatic provider fallback or retry was attempted. " +
            type(exc).__name__ + ": " + str(exc)[:250]
        ) from None

    return result, {
        "provider": online_provider,
        "fallback_used": False,
        "local_attempts": 0
    }




def _expand_model_pool(task_name, functions):
    """Expand each configured provider into stage-aware model candidates."""
    try:
        try:
            from engine.model_router import expand_candidates
        except ImportError:
            from model_router import expand_candidates
        return expand_candidates(task_name, functions)
    except Exception:
        # Router configuration must never disable the legacy provider path.
        return list(functions)


def _run_cloud_candidates(
    task_name, online_function, prompt, validator, output_type,
    secondary_function=None, max_completion_tokens=None,
    cloud_timeout=None, cloud_queue_timeout=None, cloud_budget_seconds=None,
    retry_rate_limits=True
):
    """Route through OmniRoute first, then direct Gemini/Groq emergency adapters."""
    cloud_errors = []
    cloud_started = time.monotonic()
    base_functions = []
    omni_enabled = _omniroute_is_enabled()
    guardian_task = "guardian" in str(task_name).casefold()
    # OmniRoute is the routing layer, not another writer at the end of the
    # provider list. It receives the request first and selects among its own
    # configured provider connections using the "auto" route. Direct adapters
    # remain independent emergency fallbacks if the gateway is unavailable.
    if omni_enabled and not guardian_task:
        base_functions.append(_omniroute)
    if online_function is not None:
        base_functions.append(online_function)
    if secondary_function is not None and secondary_function is not online_function:
        base_functions.append(secondary_function)
    cloud_functions = _expand_model_pool(task_name, base_functions)

    repair_feedback = []
    attempted_models = []
    for candidate_index, cloud_function in enumerate(cloud_functions):
        provider_name = getattr(cloud_function, "__name__", "")
        provider = (
            "GROQ" if provider_name in {"_groq", "_groq_script"}
            else provider_name.replace("_", "").upper() or "ONLINE_PROVIDER"
        )
        model_id = getattr(cloud_function, "_mythveil_model_id", None)
        if provider_name == "_omniroute":
            model_id = _omniroute_default_model()
        attempted_models.append({
            "provider": provider,
            "model": model_id or "configured-default"
        })
        attempt_prompt = prompt
        if repair_feedback:
            attempt_prompt += (
                "\n\nVALIDATION FAILURES FROM PREVIOUS WRITERS — correct these specifically: "
                + " | ".join(repair_feedback[-3:])[:1200]
                + ". Recheck the full narration word count, exact scene transcript partition, "
                  "dialogue-to-narration matching, and stable character identity across scenes."
            )
        for attempt in range(2):
            call_timeout = cloud_timeout
            if cloud_budget_seconds is not None:
                remaining = float(cloud_budget_seconds) - (time.monotonic() - cloud_started)
                if remaining <= 0:
                    cloud_errors.append(provider + ": shared cloud generation budget exhausted.")
                    break
                call_timeout = remaining if call_timeout is None else min(float(call_timeout), remaining)
            call_kwargs = {}
            if call_timeout is not None:
                call_kwargs["timeout"] = call_timeout
            if cloud_queue_timeout is not None:
                call_kwargs["queue_timeout"] = cloud_queue_timeout
            if max_completion_tokens is not None and provider_name in {"_groq", "_groq_script", "_omniroute"}:
                call_kwargs["max_completion_tokens"] = max_completion_tokens
            # The model-router candidate wrapper owns model_id injection.
            # Do not also pass it here: nested provider wrappers must receive it once.
            try:
                raw = cloud_function(attempt_prompt, **call_kwargs)
            except Exception as exc:
                message = str(exc)
                detail = type(exc).__name__ + ": " + message[:700]
                cloud_errors.append(provider + ": " + detail)
                repair_feedback.append(provider + " call failed: " + detail[:350])
                if attempt == 0:
                    # A provider timeout already consumed its bounded call window.
                    # Move to the next independent writer instead of repeating a slow
                    # request; only rate limits receive the optional short retry.
                    transient = any(token in message.casefold() for token in (
                        "http 500", "http 502", "http 503", "http 504",
                        "temporarily unavailable", "connection reset",
                        "connection error", "overloaded", "server error",
                        "service unavailable"
                    ))
                    rate_limited = any(token in message.casefold() for token in (
                        "http 429", "rate limit"
                    ))
                    if retry_rate_limits and rate_limited:
                        transient = True
                    if transient:
                        if rate_limited:
                            time.sleep(3)
                        attempt_prompt = (
                            prompt + "\n\nRETRY AFTER THE PREVIOUS WRITER FAILURE. "
                            "Provider error: " + detail[:350] + ". Generate the complete "
                            "script from scratch as valid JSON. Do not return an empty, "
                            "partial, or placeholder response. Satisfy every narration, "
                            "duration, scene, dialogue, character and required-field rule."
                        )
                        continue
                break

            try:
                result = validator(_extract_json(raw, allow_any_json=(output_type == "json")))
                return result, {
                    "provider": provider, "model": model_id,
                    "fallback_used": candidate_index > 0,
                    "cloud_attempts": len(cloud_errors) + 1,
                    "cloud_candidates_considered": len(cloud_functions),
                    "attempted_models": attempted_models,
                    "cloud_errors": cloud_errors
                }
            except Exception as exc:
                detail = type(exc).__name__ + ": " + str(exc)
                cloud_errors.append(provider + " validation: " + detail[:500])
                repair_feedback.append(detail[:350])
                if attempt == 0:
                    attempt_prompt = (
                        prompt + "\n\nREPAIR YOUR PREVIOUS JSON RESPONSE. "
                        "The previous response failed validation with: "
                        + detail[:350] + ". Return a complete corrected JSON object. "
                        "Preserve its useful content and factual caution; do not invent "
                        "sources or claims. Check every numeric and structural constraint."
                    )
                    continue
                break

    # Production content uses only configured cloud writers. If all candidates
    # fail validation, preserve the job as retryable and report provider failures.
    cloud_summary = " | ".join(error[:180] for error in cloud_errors)
    raise RuntimeError(
        task_name + " could not produce a valid result from the configured cloud writers. "
        "No local model fallback is configured; the job must remain retryable. "
        "Cloud failures: " + cloud_summary[:700]
    ) from None


def _repair_explainer_scenes(narration, scenes, workflow_name, default_mood):
    """Repair missing visual metadata without inventing narration or factual claims."""
    if not isinstance(scenes, list) or not scenes:
        raise ValueError(workflow_name + " script needs at least one scene.")
    if not all(isinstance(scene, dict) for scene in scenes):
        raise ValueError(workflow_name + " script contains a non-object scene.")
    words = str(narration).split()
    token_pattern = re.compile(r"\w+", re.UNICODE)
    tokens = lambda value: token_pattern.findall(str(value).casefold())
    segments = [" ".join(str(scene.get("narration_segment", "")).split()) for scene in scenes]
    if tokens(narration) != tokens(" ".join(segments)):
        base, remainder = divmod(len(words), len(scenes))
        cursor = 0
        segments = []
        for index in range(len(scenes)):
            take = base + (1 if index < remainder else 0)
            segments.append(" ".join(words[cursor:cursor + take]))
            cursor += take
    clean, seen = [], set()
    for index, scene in enumerate(scenes, 1):
        segment = segments[index - 1]
        beat = " ".join(str(scene.get("beat", "")).split())[:160]
        if not beat or beat.casefold() in seen:
            source = segment or str(scene.get("story_action", ""))
            beat = " ".join(re.findall(r"\w+", source)[:7]) or ("Scene " + str(index) + " progression")
            if beat.casefold() in seen:
                beat = beat[:125] + " — scene " + str(index)
        seen.add(beat.casefold())
        environment = " ".join(str(scene.get("environment", "")).split()) or "A clear, topic-specific setting for a physical mechanism demonstration"
        mood = " ".join(str(scene.get("mood", "")).split()) or default_mood
        action = " ".join(str(scene.get("story_action", "")).split()) or "The guide demonstrates the physical step described in this narration beat"
        label = " ".join(str(scene.get("visual_label", "")).split())
        if not 2 <= len(label.split()) <= 4:
            label_words = beat.split()[:3]
            label = " ".join(label_words) if len(label_words) >= 2 else "Mechanism Step " + str(index)
        guide = " ".join(str(scene.get("guide_action", "")).split())
        props = scene.get("background_props")
        if not isinstance(props, list):
            props = []
        props = [item.strip()[:80] for item in props if isinstance(item, str) and item.strip()][:4]
        raw_direction = scene.get("visual_direction", scene.get("visual", {}))
        if not isinstance(raw_direction, dict):
            raw_direction = {}
        raw_subjects = raw_direction.get("subjects", [])
        subjects = []
        if isinstance(raw_subjects, list):
            for subject_index, subject in enumerate(raw_subjects[:8], 1):
                if not isinstance(subject, dict):
                    continue
                kind = str(subject.get("kind", "unknown")).strip().casefold().replace("-", "_")
                if kind not in {"human", "humanoid", "quadruped", "bird", "aquatic", "reptile",
                                "invertebrate", "mythic_creature", "vehicle", "object",
                                "environment", "abstract", "unknown"}:
                    kind = "unknown"
                description = " ".join(str(subject.get("description", "")).split())[:500]
                if kind not in {"environment", "abstract"} and not description:
                    continue
                subjects.append({
                    "id": str(subject.get("id") or ("subject_" + str(subject_index)))[:64],
                    "kind": kind, "description": description,
                    "animate": bool(subject.get("animate", True)),
                    "story_role": " ".join(str(subject.get("story_role", "")).split())[:120],
                })
        raw_camera = raw_direction.get("camera", {})
        if isinstance(raw_camera, str):
            raw_camera = {"shot": raw_camera}
        if not isinstance(raw_camera, dict):
            raw_camera = {}
        camera = {
            "shot": " ".join(str(raw_camera.get("shot", "motivated")).split())[:60],
            "move": str(raw_camera.get("move", "push_in")).strip().casefold(),
            "angle": " ".join(str(raw_camera.get("angle", "eye_level")).split())[:40],
            "framing": " ".join(str(raw_camera.get("framing", "subject_led")).split())[:60],
            "focus_subject_id": str(raw_camera.get("focus_subject_id", "")).strip()[:64],
        }
        raw_camera_keys = raw_camera.get("keyframes", [])
        if isinstance(raw_camera_keys, list):
            camera["keyframes"] = [
                {key: item[key] for key in ("t", "x", "y", "zoom", "rotation", "focus", "blur")
                 if key in item}
                for item in raw_camera_keys[:12] if isinstance(item, dict)
            ]
        composition = raw_direction.get("composition", {})
        if not isinstance(composition, dict):
            composition = {}
        composition = {
            "shot_size": " ".join(str(composition.get("shot_size", camera["shot"])).split())[:40],
            "angle": " ".join(str(composition.get("angle", camera["angle"])).split())[:40],
            "framing": " ".join(str(composition.get("framing", camera["framing"])).split())[:60],
            "focus_subject_id": str(composition.get("focus_subject_id", camera["focus_subject_id"])).strip()[:64],
            "foreground": [" ".join(str(x).split())[:100] for x in composition.get("foreground", [])[:4] if isinstance(x, str)] if isinstance(composition.get("foreground", []), list) else [],
            "midground": [" ".join(str(x).split())[:100] for x in composition.get("midground", [])[:4] if isinstance(x, str)] if isinstance(composition.get("midground", []), list) else [],
            "background": [" ".join(str(x).split())[:100] for x in composition.get("background", [])[:4] if isinstance(x, str)] if isinstance(composition.get("background", []), list) else [],
        }
        lighting_raw = raw_direction.get("lighting", {})
        if not isinstance(lighting_raw, dict):
            lighting_raw = {}
        lighting = {
            key: " ".join(str(lighting_raw.get(key, default)).split())[:100]
            for key, default in (("key", "motivated cinematic key light"),
                                 ("fill", "soft environmental fill"),
                                 ("rim", "subtle subject separation"),
                                 ("atmosphere", mood))
        }
        for subject in subjects:
            raw_subject = next((item for item in raw_subjects
                                if isinstance(item, dict)
                                and str(item.get("id") or "").strip() == subject["id"]), {})
            subject["action"] = " ".join(str(raw_subject.get("action", "")).split())[:220]
            subject["depth"] = str(raw_subject.get("depth", "midground")).strip().casefold()
            if subject["depth"] not in {"foreground", "midground", "background"}:
                subject["depth"] = "midground"
            subject["continuity_key"] = str(raw_subject.get("continuity_key", subject["id"])).strip()[:64]
            position = raw_subject.get("screen_position", {})
            if isinstance(position, dict):
                try:
                    px, py = float(position.get("x", 0.5)), float(position.get("y", 0.55))
                    if not (0.0 <= px <= 1.0 and 0.0 <= py <= 1.0):
                        raise ValueError
                    subject["screen_position"] = {"x": px, "y": py}
                except (TypeError, ValueError):
                    subject["screen_position"] = {"x": 0.5, "y": 0.55}
            raw_subject_motion = raw_subject.get("motion", [])
            subject["motion"] = []
            if isinstance(raw_subject_motion, list):
                for event in raw_subject_motion[:8]:
                    if isinstance(event, dict):
                        subject["motion"].append({
                            "start": event.get("start", 0),
                            "end": event.get("end", 1),
                            "action": " ".join(str(event.get("action", "")).split())[:180],
                            "interaction": " ".join(str(event.get("interaction", "")).split())[:180],
                            "target_subject_id": str(event.get("target_subject_id", "")).strip()[:64],
                        })
        raw_motion = raw_direction.get("motion_timeline", {})
        if not isinstance(raw_motion, dict):
            raw_motion = {}
        environment_motion = []
        supplied_environment = raw_motion.get("environment", [])
        if isinstance(supplied_environment, list):
            for item in supplied_environment[:12]:
                if isinstance(item, dict):
                    environment_motion.append({
                        "start": item.get("start", 0), "end": item.get("end", 1),
                        "action": " ".join(str(item.get("action", "")).split())[:220],
                    })
        subject_motion = []
        supplied_subject_motion = raw_motion.get("subjects", [])
        if isinstance(supplied_subject_motion, list):
            for item in supplied_subject_motion[:8]:
                if isinstance(item, dict):
                    subject_motion.append({
                        "subject_id": str(item.get("subject_id", "")).strip()[:64],
                        "events": [{
                            "start": event.get("start", 0), "end": event.get("end", 1),
                            "action": " ".join(str(event.get("action", "")).split())[:180],
                            "interaction": " ".join(str(event.get("interaction", "")).split())[:180],
                            "target_subject_id": str(event.get("target_subject_id", "")).strip()[:64],
                        } for event in item.get("events", [])[:8] if isinstance(event, dict)]
                    })
        transition_raw = raw_direction.get("transition_out", {})
        if not isinstance(transition_raw, dict):
            transition_raw = {}
        transition = {
            "type": str(transition_raw.get("type", "cut")).strip().casefold(),
            "match_subject_id": str(transition_raw.get("match_subject_id", "")).strip()[:64],
            "duration_seconds": transition_raw.get("duration_seconds", 0.25),
        }
        if transition["type"] not in {"cut", "match_cut", "whip_pan", "dissolve", "fade", "shape_match"}:
            transition["type"] = "cut"
        direction = {
            "visual_language": " ".join(str(raw_direction.get("visual_language", "illustrated_documentary")).split())[:120],
            "subjects": subjects, "camera": camera,
            "composition": composition, "lighting": lighting,
            "motion_timeline": {"environment": environment_motion, "subjects": subject_motion},
            "transition_out": transition,
        }
        clean_scene = {
            "beat": beat[:160], "narration_segment": segment,
            "environment": environment[:160], "mood": mood[:80],
            "story_action": action[:200], "background_props": props,
            "visual_label": label[:50], "visual_direction": direction,
        }
        if guide:
            clean_scene["guide_action"] = guide[:140]
        clean.append(clean_scene)
    if tokens(narration) != tokens(" ".join(scene["narration_segment"] for scene in clean)):
        raise ValueError(workflow_name + " narration could not be safely aligned to its scenes.")
    return clean

def _validate_trends(data, niche=None):
    niche = niche or load_niche()
    rules = niche.get("trend_rules", {})
    ideas = data.get("ideas")
    minimum = int(rules.get("ideas_per_trend", 2))

    if not isinstance(ideas, list) or len(ideas) < minimum:
        raise ValueError("Trend output contains too few ideas.")

    clean = []
    for item in ideas:
        if not isinstance(item, dict):
            raise ValueError("Trend idea must be an object.")
        title = str(item.get("title", "")).strip()
        premise = str(item.get("premise", "")).strip()

        if not title or not premise:
            raise ValueError("Trend idea is missing its title or premise.")

        clean.append({
            "title": title[:100],
            "premise": premise[:1200],
            "trend_context": str(item.get("trend_context", ""))[:500]
        })

    return {"ideas": clean}


def _build_scene_plan(narration, niche):
    """Build an adaptive visual plan without imposing a fixed scene count."""
    text = " ".join(str(narration or "").split())
    if not text:
        raise ValueError("Narration is empty; no visual plan can be built.")

    sentences = [
        part.strip()
        for part in re.split(r"(?<=[.!?])\s+", text)
        if part.strip()
    ] or [text]

    # Split genuinely long beats, then combine fragments too small to carry
    # a useful visual moment. The story determines the count; no quota does.
    chunks = []
    for sentence in sentences:
        words = sentence.split()
        if len(words) <= 34:
            chunks.append(sentence)
            continue
        start_word = 0
        while start_word < len(words):
            end_word = min(start_word + 28, len(words))
            if end_word < len(words):
                boundary = max(
                    (i for i in range(start_word + 16, end_word + 1)
                     if words[i - 1].endswith((",", ";", ":"))),
                    default=end_word,
                )
                end_word = boundary
            chunks.append(" ".join(words[start_word:end_word]))
            start_word = end_word

    merged = []
    for chunk in chunks:
        if merged and len(merged[-1].split()) < 7:
            merged[-1] = merged[-1] + " " + chunk
        else:
            merged.append(chunk)
    if len(merged) > 1 and len(merged[-1].split()) < 7:
        merged[-2] = merged[-2] + " " + merged[-1]
        merged.pop()
    chunks = merged or [text]

    visual_style = str(
        niche.get("script_rules", {}).get("visual_style", "")
    ).strip()

    scenes = []
    for segment in chunks:
        beat = " ".join(segment.split()[:12]).strip()
        prompt = (
            "Create one coherent cinematic vertical 9:16 image showing the "
            "specific moment described by this narration: " + segment +
            ". Depict only details supported by this passage. Choose a clear "
            "subject, action, setting, composition, lighting and atmosphere. "
            "No text, captions, collage or storyboard."
        )
        if visual_style:
            prompt += " Assigned visual style: " + visual_style
        scenes.append({
            "beat": beat[:300],
            "narration_segment": segment,
            "prompt": prompt[:1500]
        })
    return scenes


def _validate_script(data, niche):
    title = data.get("title")
    narration = data.get("narration")
    scenes = data.get("scenes")
    if not isinstance(title, str) or not title.strip():
        raise ValueError("Script title is missing.")
    if not isinstance(narration, str):
        raise ValueError("Script narration is missing.")
    if not narration.strip():
        raise ValueError("Script narration is empty.")
    valid_scenes = isinstance(scenes, list) and len(scenes) >= 1
    if valid_scenes:
        valid_scenes = all(
            isinstance(scene, dict)
            and isinstance(scene.get("beat"), str)
            and bool(scene["beat"].strip())
            and isinstance(scene.get("prompt"), str)
            and bool(scene["prompt"].strip())
            and len(scene["prompt"]) <= 1500
            and isinstance(scene.get("narration_segment"), str)
            and bool(scene["narration_segment"].strip())
            for scene in scenes
        )

    if valid_scenes:
        source_tokens = re.findall(r"\w+", narration.casefold())
        planned_tokens = re.findall(
            r"\w+",
            " ".join(scene["narration_segment"] for scene in scenes).casefold()
        )
        valid_scenes = source_tokens == planned_tokens

    if not valid_scenes:
        scenes = _build_scene_plan(narration, niche)

    cleaned = []
    for number, scene in enumerate(scenes, 1):
        if not isinstance(scene, dict):
            raise ValueError(f"Scene {number} is invalid.")
        beat = str(scene.get("beat", "")).strip()
        prompt = str(scene.get("prompt", "")).strip()
        narration_segment = str(scene.get("narration_segment", "")).strip()
        if not beat or not prompt or not narration_segment:
            raise ValueError(
                f"Scene {number} needs a beat, narration segment and visual prompt."
            )
        cleaned.append({
            "beat": beat[:300],
            "narration_segment": narration_segment,
            "prompt": prompt[:1500]
        })

    script_tokens = re.findall(r"\w+", narration.casefold())
    scene_tokens = re.findall(
        r"\w+",
        " ".join(scene["narration_segment"] for scene in cleaned).casefold()
    )
    if script_tokens != scene_tokens:
        raise ValueError(
            "Scene narration segments must cover the complete narration "
            "in the original order without omissions or additions."
        )

    return {
        "schema_version": 1,
        "title": title.strip()[:100],
        "narration": " ".join(narration.split()),
        "scenes": cleaned
    }



def discover_trends(niche_path=None):
    niche = load_niche(niche_path)
    rules = niche.get("trend_rules", {})
    count = int(rules.get("ideas_per_trend", 2))
    domain_signals, domain_errors = collect_idea_signals(
        str(niche.get("display_name") or niche.get("niche_id") or "general discovery"),
        per_group=2,
    )
    domain_signal_lines = format_idea_signals(domain_signals, limit=10)
    prompt_niche = json.loads(json.dumps(niche))
    prompt_niche.pop("content_types", None)
    prompt_niche.get("trend_rules", {}).pop("idea_types", None)
    prompt_niche.pop("metadata_rules", None)
    prompt_niche.get("script_rules", {}).pop("content_type_labels", None)

    prompt = f"""
Discover {count} distinct short-video ideas that genuinely belong to this
Admin-assigned niche. The niche defines the subject boundary, not a fixed
format or a limited menu of idea categories.

Explore any useful or interesting angle: current developments, enduring
questions, science, history, culture, human experiences, discoveries,
unusual phenomena, practical knowledge, mysteries, hypothetical situations,
or original creative directions. These are examples, not an exhaustive list.
Do not choose, label or return an idea type or content type. Let each subject
determine its own angle.

Niche configuration: {json.dumps(prompt_niche, ensure_ascii=False)}
Topic categories: {json.dumps(niche.get("topic_categories", []), ensure_ascii=False)}

Publisher-domain discovery leads (inspiration only; verify facts before presenting them):
{chr(10).join(domain_signal_lines) if domain_signal_lines else "No publisher leads retrieved; evergreen discovery remains available."}
Unavailable domain groups: {", ".join(domain_errors) if domain_errors else "none"}.

Use current patterns only when supported by reliable available knowledge.
Never invent claims about live trends, statistics, real incidents, real
people, sources, submissions or folklore. If current trend data is unavailable,
strong evergreen and original ideas are welcome. Clearly distinguish factual
information, uncertainty, speculation and invention.

Return JSON with an ideas array. Each idea must contain only:
title, premise, trend_context.
Return at least {count} distinct ideas.
"""

    result, provider = _run_cloud_candidates(
        "Trend discovery", _groq, prompt,
        lambda data: _validate_trends(data, niche), "ideas",
        secondary_function=_gemini
    )

    output = ROOT / "trend_ideas.json"
    if output.exists():
        raise FileExistsError("trend_ideas.json already exists; refusing to overwrite.")

    package = {
        "schema_version": 1,
        "niche_id": niche["niche_id"],
        "niche_config_snapshot": niche,
        "provider": provider,
        "ideas": result["ideas"]
    }
    output.write_text(
        json.dumps(package, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8"
    )
    return output, package


def _clean_motion_tracks(raw, label, minimum=2, maximum=4):
    if not isinstance(raw, list) or not minimum <= len(raw) <= maximum:
        raise ValueError(f"{label} needs {minimum}-{maximum} timed action tracks.")
    cleaned, cursor = [], 0.0
    for track in raw:
        if not isinstance(track, dict):
            raise ValueError(f"{label} contains an invalid action track.")
        start, end = track.get("start"), track.get("end")
        action = str(track.get("action", "")).strip()
        if (isinstance(start, bool) or isinstance(end, bool)
            or not isinstance(start, (int, float))
            or not isinstance(end, (int, float))
            or abs(float(start) - cursor) > 0.00001
            or not cursor < float(end) <= 1.0 or not action):
            raise ValueError(f"{label} timeline must be continuous from 0 to 1.")
        cleaned.append({"start": float(start), "end": float(end), "action": action[:180]})
        cursor = float(end)
    if abs(cursor - 1.0) > 0.00001:
        raise ValueError(f"{label} timeline must end at 1.0.")
    return cleaned



def _repair_scene_narration_segments(narration, scenes):
    """Rebuild scene transcript boundaries from the authoritative narration."""
    if not isinstance(scenes, list) or len(scenes) < 1:
        return scenes
    if not all(isinstance(scene, dict) for scene in scenes):
        return scenes

    text = " ".join(str(narration).split())
    count = len(scenes)
    chunks = [
        part.strip()
        for part in re.split(r"(?<=[.!?])\s+", text)
        if part.strip()
    ]
    if not chunks:
        chunks = [text] if text else []

    while len(chunks) < count:
        # Prefer splitting the longest sentence, but do not give up merely
        # because another sentence is a one-word exclamation ("Run!").
        candidates = [
            i for i, chunk in enumerate(chunks)
            if len(chunk.split()) > 1
        ]
        if not candidates:
            # The narration has enough words for the requested scene count;
            # sentence boundaries alone are simply too coarse.
            words = text.split()
            if len(words) < count:
                return scenes
            chunks = []
            base, extra = divmod(len(words), count)
            cursor = 0
            for index in range(count):
                width = base + (1 if index < extra else 0)
                chunks.append(" ".join(words[cursor:cursor + width]))
                cursor += width
            break
        index = max(candidates, key=lambda i: len(chunks[i].split()))
        words = chunks[index].split()
        middle = len(words) // 2
        chunks[index:index + 1] = [
            " ".join(words[:middle]), " ".join(words[middle:])
        ]

    while len(chunks) > count:
        index = min(
            range(len(chunks) - 1),
            key=lambda i: len(chunks[i].split()) + len(chunks[i + 1].split())
        )
        chunks[index:index + 2] = [
            chunks[index] + " " + chunks[index + 1]
        ]

    if len(chunks) != count or any(not chunk for chunk in chunks):
        return scenes

    dialogue_records = []
    for scene in scenes:
        lines = scene.get("dialogue", [])
        if isinstance(lines, list):
            dialogue_records.extend(
                line for line in lines if isinstance(line, dict)
            )

    for scene, chunk in zip(scenes, chunks):
        scene["narration_segment"] = chunk
        scene["dialogue"] = []

    for line in dialogue_records:
        spoken = " ".join(str(line.get("text", "")).split())
        if not spoken:
            continue
        spoken_folded = spoken.casefold()
        for scene in scenes:
            segment = " ".join(scene["narration_segment"].split())
            if spoken_folded in segment.casefold():
                scene["dialogue"].append(line)
                break

    return scenes



def _expand_short_illustrated_scene_plan(narration, scenes, minimum=5):
    """Compatibility shim: preserve authored scenes without artificial padding."""
    return scenes


def _normalise_character_timeline(char, visual, character_id, is_speaker=False):
    """Preserve valid authored tracks; deterministically repair incomplete AI tracks."""
    raw = char.get("timeline")
    valid = isinstance(raw, list) and 2 <= len(raw) <= 5
    cleaned, cursor = [], 0.0
    if valid:
        for track in raw:
            if not isinstance(track, dict):
                valid = False
                break
            start, end = track.get("start"), track.get("end")
            action = str(track.get("action", "")).strip()
            if (isinstance(start, bool) or isinstance(end, bool)
                or not isinstance(start, (int, float))
                or not isinstance(end, (int, float))
                or abs(float(start) - cursor) > 0.00001
                or not cursor < float(end) <= 1.0 or not action):
                valid = False
                break
            cleaned.append({
                "start": float(start), "end": float(end), "action": action[:180]
            })
            cursor = float(end)
        if abs(cursor - 1.0) > 0.00001:
            valid = False

    if not valid:
        actor_action = str(char.get("action", "")).strip()
        scene_action = str(visual.get("action", "")).strip()
        if not actor_action:
            raise ValueError(
                f"Character {character_id} needs a physical action before timeline repair."
            )
        first = actor_action
        second = (
            "continues the physical movement and turns the full body toward "
            "the story consequence: " + scene_action
        )
        cleaned = [
            {"start": 0.0, "end": 0.5, "action": first[:180]},
            {"start": 0.5, "end": 1.0, "action": second[:180]},
        ]

    if is_speaker and not re.search(
        r"\b(speak|speaks|speaking|talk|talks|says|reply|replies|whisper|whispers|shout|shouts)\b",
        " ".join(item["action"] for item in cleaned).casefold()
    ):
        cleaned[0]["action"] = ("speaks the line while " + cleaned[0]["action"])[:180]
    return cleaned


def _repair_illustrated_script_schema(data):
    """Repair only recoverable schema omissions; never invent missing story visuals or identity."""
    if not isinstance(data, dict):
        raise ValueError("Script must be a JSON object.")
    repaired = json.loads(json.dumps(data))
    narration = repaired.get("narration")
    scenes = repaired.get("scenes")
    if not isinstance(narration, str) or not isinstance(scenes, list):
        return repaired
    if all(isinstance(scene, dict) for scene in scenes):
        source_tokens = re.findall(r"\w+", narration.casefold())
        current_tokens = re.findall(
            r"\w+", " ".join(str(scene.get("narration_segment", "")) for scene in scenes).casefold()
        )
        if source_tokens != current_tokens:
            repaired["scenes"] = _repair_scene_narration_segments(narration, scenes)
            scenes = repaired["scenes"]
    for scene in scenes:
        if not isinstance(scene, dict):
            continue
        segment = str(scene.get("narration_segment", "")).strip()
        if not str(scene.get("beat", "")).strip() and segment:
            scene["beat"] = " ".join(segment.split())[:240]
        visual = scene.get("visual")
        if not isinstance(visual, dict):
            # Some writers place the same grounded visual fields at scene level.
            # Rehome them, but never invent a setting or action.
            if str(scene.get("setting", "")).strip() and str(scene.get("action", "")).strip():
                visual = {
                    "setting": scene["setting"], "action": scene["action"],
                    "characters": scene.get("characters", []),
                    "props": scene.get("props", []),
                }
                scene["visual"] = visual
            else:
                continue
        if "characters" not in visual:
            visual["characters"] = []
        if "props" not in visual:
            visual["props"] = []
        characters = visual.get("characters")
        if not isinstance(characters, list):
            continue
        dialogue = scene.get("dialogue", [])
        if not isinstance(dialogue, list):
            dialogue = []
        for character in characters:
            if not isinstance(character, dict):
                continue
            old_id = str(character.get("character_id", "")).strip()
            name = str(character.get("name", "")).strip()
            identity_source = name or old_id
            if identity_source:
                slug = re.sub(r"[^A-Za-z0-9_-]+", "_", identity_source).strip("_")[:64]
                if slug and not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", old_id):
                    character["character_id"] = slug
                    for line in dialogue:
                        if isinstance(line, dict) and str(line.get("speaker_id", "")).strip() == old_id:
                            line["speaker_id"] = slug
                if not name:
                    character["name"] = re.sub(r"[_-]+", " ", identity_source).strip().title()[:80]
            if not str(character.get("action", "")).strip():
                scene_action = str(visual.get("action", "")).strip()
                if scene_action:
                    character["action"] = scene_action[:220]
            if not str(character.get("design", "")).strip():
                supplied = next((str(character.get(key, "")).strip()
                                 for key in ("appearance", "visual_description", "description")
                                 if str(character.get(key, "")).strip()), "")
                if supplied:
                    character["design"] = ("Original fictional character: " + supplied)[:1200]
    return repaired


def _validate_illustrated_2d_script(data, niche, mode=CF):
    """Validate original fictional humanoid characters and connected scene actions."""
    # Shared script validation is mode-agnostic. Renderer-specific constraints
    # belong to the selected video branch after story approval.
    data = _repair_illustrated_script_schema(data)
    title, narration, scenes = data.get("title"), data.get("narration"), data.get("scenes")
    if not isinstance(title, str) or not title.strip():
        raise ValueError("Script title is missing.")
    if not isinstance(narration, str) or not narration.strip():
        raise ValueError("Script narration is missing.")
    if not isinstance(scenes, list):
        raise ValueError("Script scenes must be a JSON array.")
    scenes = _expand_short_illustrated_scene_plan(narration, scenes)
    if len(scenes) < 1:
        raise ValueError("Script must contain at least one story-driven scene.")
    invalid_scenes = [
        number for number, scene in enumerate(scenes, 1)
        if not isinstance(scene, dict)
    ]
    if invalid_scenes:
        raise ValueError(
            "Scene entries must be JSON objects; invalid scene number(s): "
            + ", ".join(str(number) for number in invalid_scenes[:5]) + "."
        )
    source_tokens = re.findall(r"\w+", narration.casefold())
    scene_tokens = re.findall(r"\w+", " ".join(
        str(x.get("narration_segment", "")) for x in scenes if isinstance(x, dict)
    ).casefold())
    if source_tokens != scene_tokens:
        scenes = _repair_scene_narration_segments(narration, scenes)
        scene_tokens = re.findall(r"\w+", " ".join(
            str(x.get("narration_segment", "")) for x in scenes
            if isinstance(x, dict)
        ).casefold())
        if source_tokens != scene_tokens:
            raise ValueError(
                "Scene narration could not be safely aligned to the complete narration."
            )

    registry, cleaned = {}, []
    positions = {"left": 0.27, "center": 0.50, "right": 0.73}
    for number, scene in enumerate(scenes, 1):
        if not isinstance(scene, dict):
            raise ValueError(f"Scene {number} is invalid.")
        beat = str(scene.get("beat", "")).strip()
        segment = str(scene.get("narration_segment", "")).strip()
        visual = scene.get("visual")
        if not beat or not segment or not isinstance(visual, dict):
            raise ValueError(f"Scene {number} needs beat, narration_segment and visual.")
        setting = str(visual.get("setting", "")).strip()
        action = str(visual.get("action", "")).strip()
        if not setting or not action:
            raise ValueError(f"Scene {number} needs a specific setting and visible action.")
        characters = visual.get("characters")
        props = visual.get("props", [])
        if not isinstance(characters, list) or len(characters) > 4:
            raise ValueError(f"Scene {number} characters must be a list of zero to four animated characters.")
        if not isinstance(props, list) or len(props) > 8:
            raise ValueError(f"Scene {number} props must be a list of at most 8 items.")
        # All renderer-specific motion data is compiled downstream from this
        # common scene description; it is not part of the shared story contract.
        clean_motion_timeline = None
        dialogue = scene.get("dialogue", [])
        if not isinstance(dialogue, list):
            # Narration is the authoritative spoken transcript. A malformed
            # optional speaker-metadata field must not invalidate an otherwise
            # complete story or force another costly cloud generation.
            dialogue = []
        canonical_leads = {
            "bull_lead": (
                "Bull", "male",
                "Original fictional bull-headed humanoid with an unmistakably bovine head, broad padded muzzle, two visible nostrils, expressive bovine eyes, mobile ears, swept curved horns, short russet fur, thick neck, powerful upright humanoid torso and arms, digitigrade legs, split hooves, a long tufted tail and a practical charcoal travel coat."
            ),
            "serpent_lead": (
                "Serpent", "female",
                "Original fictional serpent-headed humanoid with a clearly reptilian wedge-shaped head, slit-pupil eyes, jade scales, subtle expandable cobra hood, upright humanoid torso and arms, long muscular tail, digitigrade stance and a dark indigo travel mantle."
            ),
        }
        # Preserve exact canonical designs only if an optional mascot is explicitly selected;
        # no default lead is inserted and arbitrary premise-specific characters remain valid.
        for char in characters if isinstance(characters, list) else []:
            if not isinstance(char, dict):
                continue
            cid = str(char.get("character_id", "")).strip()
            name_key = str(char.get("name", "")).strip().casefold()
            if cid not in canonical_leads:
                if name_key == "bull":
                    cid = "bull_lead"
                elif name_key == "serpent":
                    cid = "serpent_lead"
            if cid in canonical_leads:
                canonical_name, canonical_voice, canonical_design = canonical_leads[cid]
                char["character_id"] = cid
                char["name"] = canonical_name
                char["voice_profile"] = canonical_voice
                char["design"] = canonical_design
                if not str(char.get("action", "")).strip():
                    char["action"] = action
        visible_characters = [
            item for item in characters if isinstance(item, dict)
        ] if isinstance(characters, list) else []
        visible_ids = {
            str(item.get("character_id", "")).strip() for item in visible_characters
        }
        # If a line names one of the two canonical leads but the model omitted
        # that speaker from the scene, add the same stable lead as a visible actor.
        for line in dialogue:
            if not isinstance(line, dict):
                continue
            hinted_id = str(line.get("speaker_id", "")).strip()
            hinted_name = str(line.get("speaker_name") or line.get("speaker") or "").strip().casefold()
            canonical_id = hinted_id if hinted_id in canonical_leads else (
                "bull_lead" if hinted_name == "bull" else
                "serpent_lead" if hinted_name == "serpent" else None
            )
            if canonical_id and canonical_id not in visible_ids:
                if len(visible_characters) >= 4:
                    raise ValueError(
                        f"Scene {number} omits visible speaker {canonical_id} and already has four characters."
                    )
                canonical_name, canonical_voice, canonical_design = canonical_leads[canonical_id]
                added = {
                    "character_id": canonical_id, "name": canonical_name,
                    "voice_profile": canonical_voice, "design": canonical_design,
                    "position": "right" if canonical_id == "serpent_lead" else "left",
                    "expression": "speaking", "action": action,
                }
                characters.append(added)
                visible_characters.append(added)
                visible_ids.add(canonical_id)
        for line in dialogue:
            if not isinstance(line, dict):
                continue
            speaker_id = str(line.get("speaker_id", "")).strip()
            if speaker_id in visible_ids:
                continue
            speaker_hint = str(
                line.get("speaker_name") or line.get("speaker") or speaker_id
            ).strip().casefold()
            matches = [
                item for item in visible_characters
                if speaker_hint in {
                    str(item.get("name", "")).strip().casefold(),
                    str(item.get("character_id", "")).strip().casefold(),
                }
            ]
            if len(matches) == 1:
                line["speaker_id"] = str(matches[0]["character_id"]).strip()
        speaker_ids = {
            str(line.get("speaker_id", "")).strip()
            for line in dialogue if isinstance(line, dict)
        }
        clean_chars = []
        for char in characters:
            if not isinstance(char, dict):
                raise ValueError(f"Scene {number} contains an invalid character.")
            cid = str(char.get("character_id", "")).strip()
            name = str(char.get("name", "")).strip()
            design = str(char.get("design", "")).strip()
            actor_action = str(char.get("action", "")).strip()
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", cid):
                raise ValueError(f"Scene {number} has an invalid character_id.")
            if not name or not design or not actor_action:
                raise ValueError(f"Character {cid} needs name, stable design and physical action.")
            if len(design) < 35:
                raise ValueError(f"Character {cid} design description is too short.")
            if re.search(r"\b(real person|photorealistic|actual human|celebrity)\b", design, re.I):
                raise ValueError("Characters must be original fictional designs, not real people.")
            # voice_profile selects a stable TTS voice, not the character's identity.
            # Preserve an established profile; otherwise accept explicit voice hints,
            # then use Mythveil's known male narrator profile as a deterministic default.
            voice_profile = str(char.get("voice_profile", "")).strip().casefold()
            if voice_profile not in ("female", "male"):
                prior_profile = registry.get(cid, {}).get("voice_profile")
                voice_hint = str(
                    char.get("voice") or char.get("voice_type") or ""
                ).strip().casefold()
                if prior_profile in ("female", "male"):
                    voice_profile = prior_profile
                elif re.search(r"\b(female|feminine|woman|girl)\b", voice_hint):
                    voice_profile = "female"
                elif re.search(r"\b(male|masculine|man|boy)\b", voice_hint):
                    voice_profile = "male"
                else:
                    voice_profile = "male"
            # A character_id is the continuity key. Models sometimes paraphrase
            # a returning character's design or change its voice between scenes.
            # Keep the first scene's canonical identity and reuse it thereafter;
            # do not fail an otherwise usable script for model drift.
            if cid in registry:
                record = dict(registry[cid])
                char["name"] = record["name"]
                char["design"] = record["design"]
                char["voice_profile"] = record["voice_profile"]
            else:
                record = {"character_id": cid, "name": name[:80], "design": design[:1200],
                          "voice_profile": voice_profile}
                registry[cid] = record
            position = char.get("position", "center")
            if position not in positions:
                position = "center"
            tracks = _normalise_character_timeline(
                char, visual, cid, cid in speaker_ids
            )
            clean_chars.append({
                **record, "position": position, "action": actor_action[:220],
                "expression": str(char.get("expression", "neutral"))[:40],
                "timeline": tracks
            })
        if not isinstance(dialogue, list) or len(dialogue) > 8:
            raise ValueError(f"Scene {number} dialogue must be a list of at most 8 lines.")
        clean_dialogue = []
        for line in dialogue:
            if not isinstance(line, dict):
                # Ignore malformed optional lip-sync metadata; keep the
                # narration unchanged and fully audible.
                continue
            speaker_id = str(line.get("speaker_id", "")).strip()
            spoken = str(line.get("text", "")).strip()
            spoken = re.sub(r"^(?:Bull|Serpent)\s*:\s*", "", spoken, flags=re.I).strip()
            if not spoken or len(spoken) > 280:
                raise ValueError(f"Scene {number} dialogue text must contain 1-280 characters.")
            spoken_words = " ".join(re.findall(r"\w+", spoken.casefold()))
            segment_words = " ".join(re.findall(r"\w+", segment.casefold()))
            if not spoken_words or spoken_words not in segment_words:
                # Narration is the authoritative spoken transcript. Discard
                # model-invented dialogue metadata rather than altering narration,
                # duplicating words, or rejecting the whole script.
                continue
            speaker = next((x for x in clean_chars if x["character_id"] == speaker_id), None)
            if speaker is None:
                # Dialogue/lip-sync is optional metadata. If its speaker is
                # missing from this scene, discard that cue rather than
                # rejecting otherwise complete authoritative narration.
                continue
            speaker_actions = " ".join(x["action"] for x in speaker["timeline"]).casefold()
            if not re.search(r"\b(speak|speaks|speaking|talk|talks|says|reply|replies|whisper|whispers|shout|shouts)\b", speaker_actions):
                raise ValueError(f"Scene {number} speaker {speaker_id} needs a timed speaking action for lip motion.")
            clean_dialogue.append({
                "speaker_id": speaker_id, "speaker_name": speaker["name"],
                "text": spoken, "expression": str(line.get("expression", "speaking"))[:40],
                "delivery": str(line.get("delivery", "natural"))[:80]
            })
        cleaned.append({
            "beat": beat[:300], "narration_segment": segment,
            "dialogue": clean_dialogue,
            "visual": {
                "setting": setting[:500],
                "mood": str(visual.get("mood", "story-led"))[:80],
                "action": action[:300],
                "camera": (
                    dict(visual.get("camera")) if isinstance(visual.get("camera"), dict)
                    else str(visual.get("camera", "medium"))[:40]
                ),
                "characters": clean_chars,
                "props": [str(x)[:180] for x in props],
                "subjects": [
                    {
                        "id": str(item.get("id") or f"subject_{subject_index}")[:64],
                        "kind": str(item.get("kind", "unknown"))[:40],
                        "description": str(item.get("description", ""))[:500],
                        "animate": bool(item.get("animate", True)),
                        "story_role": str(item.get("story_role", ""))[:120],
                        "asset_ref": str(item.get("asset_ref", ""))[:240],
                    }
                    for subject_index, item in enumerate(visual.get("subjects", [])[:8], 1)
                    if isinstance(item, dict)
                ] if isinstance(visual.get("subjects", []), list) else [],
                "visual_language": str(visual.get("visual_language", "story_specific"))[:120],
                "asset_requirements": [
                    str(item)[:240] for item in visual.get("asset_requirements", [])[:16]
                    if isinstance(item, str) and item.strip()
                ] if isinstance(visual.get("asset_requirements", []), list) else [],
                **({"motion_timeline": clean_motion_timeline}
                   if clean_motion_timeline is not None else {})
            }
        })
    return {
        "schema_version": 1, "title": title.strip()[:100],
        "narration": " ".join(narration.split()), "scenes": cleaned
    }


def _script_visual_contract(mode):
    """Return the one shared story/script contract for Cf, An and Ag."""
    normalize_production_mode(mode)  # Validate assignment; never branch the story prompt.
    return """
SHARED STORY-TO-SCENE CONTRACT — IDENTICAL FOR CF, AN AND AG
Write a complete, premise-led story with connected, story-appropriate scenes.
The same narration, dialogue, scene beats, settings, subjects, props, actions,
camera intent and continuity must be usable by every Mythveil video renderer.
Do not prescribe Cf, An, Ag, OSATURA, Agnes, Cloudflare, OVH, image models,
animation engines, frame rates, rendering techniques or provider-specific art
styles. Do not include provider-specific motion_timeline or renderer fields.
Each scene has a beat, exact consecutive narration_segment, optional dialogue,
and visual data containing story-grounded setting, mood, action, camera intent,
characters, props, subjects, visual_language and optional asset_requirements.
Each character has stable identity, design, voice profile, position, expression
and concrete physical action. Preserve identity only when that character recurs.
The narration is authoritative; scene segments reproduce every spoken word
exactly once and in original order. Bull and Serpent are optional, never default.
Choose cast, location, culture, genre and story structure from the approved premise.
Return only one JSON object with schema_version, title, narration and scenes.
""".strip()

def _script_duration_contract(job, niche):
    """Return one shared duration, word-count and scene-count contract for all writers."""
    from pipeline.niche_config import resolve_target_duration, narration_word_range
    target_duration = resolve_target_duration(job, niche)
    min_words, max_words = narration_word_range(target_duration, job)
    target_scenes = "a story-appropriate number of"
    return target_duration, min_words, max_words, target_scenes


def _build_local_script_prompt(job, niche, mode):
    """Build a compact, device-friendly story prompt without the large cloud brief."""
    mode = normalize_production_mode(mode)
    if mode not in {CF, AN, AG}:
        raise ValueError("Unsupported local story production mode; choose Cf, An or Ag.")

    rules = niche.get("script_rules", {}) if isinstance(niche, dict) else {}
    selected_rules = {}
    for key in (
        "narrative_style", "tone", "truth_policy", "visual_style",
        "fiction_disclosure_required", "target_duration_seconds",
    ):
        value = rules.get(key)
        if isinstance(value, (str, bool, int, float)):
            selected_rules[key] = value

    if job.get("source_type") == "creator_submitted_topic":
        topic = (
            "Creator-submitted topic: " + str(job.get("premise", "")) +
            "\nDo not impose an unrelated niche or genre."
        )
    else:
        topic = (
            "Assigned niche: " + str(job.get("niche", niche.get("niche_id", ""))) +
            "\nNiche writing rules: " +
            json.dumps(selected_rules, ensure_ascii=False, separators=(",", ":"))
        )

    mode_rules = (
        "Use the shared story schema only. Do not add renderer-specific prompts, "
        "provider instructions, rendering technology, frame rates or motion_timeline. "
        "The selected Cf, An or Ag video branch adds its own visual-production prompts "
        "after this approved script."
    )

    target_duration, min_words, max_words, target_scenes = _script_duration_contract(job, niche)

    prompt = f"""
Write an original English script for a {target_duration}-second vertical video. Saved profile/target are authoritative; Shorts are 9:16 and never exceed 180s. Use {min_words}-{max_words} spoken words, paced naturally without padding. Hook in the first 6-12 words; don't force mystery, horror, cliffhangers or a dialogue quota.
English only for title, narration, dialogue, beats and visuals; set language="en".
Title: {str(job.get("title", ""))[:100]}
Content type: {str(job.get("content_type", "creator-selected"))[:80]}
{topic}
Write {target_scenes} connected scenes with a clear goal, obstacle, stakes, consequential choice and satisfying resolution. Match the premise; choose fiction, reconstruction, explainer or hypothetical as appropriate. Label speculation; never invent sources or present fiction as fact.
Use natural narration and purposeful dialogue. Every spoken line appears verbatim in its scene's narration_segment, belongs to a visible speaker and advances the story. Avoid padding and screenplay directions. No fixed channel cast; use only characters the story needs. Avoid default Hindu/Nepali imagery and recurring bull/serpent/naga motifs; bull_lead and serpent_lead are optional and premise-led.
Return {target_scenes} scenes: beat, narration_segment, dialogue and visual. Segments partition the complete narration exactly once, in order. Use dialogue: [] when no one speaks; otherwise lines with speaker_id, text, expression and delivery. Visual has setting, mood, action, camera (shot and optional move), characters (0-4), props (0-3), subjects (0-8), visual_language and optional asset_requirements. Each subject has id, kind (human, humanoid, quadruped, bird, aquatic, reptile, invertebrate, mythic_creature, vehicle, object, environment, abstract or unknown), description, animate and story_role. Each character has character_id, name, design, voice_profile, position, expression, action and two continuous full-body timeline tracks (0.0-0.5 and 0.5-1.0).
{mode_rules}
Return one JSON object only: schema_version, language, title, narration and scenes. No markdown or explanation.
""".strip()
    return prompt + "\n\n" + SCRIPT_GENERATION_STYLE_POLICY


def _recover_existing_script(target, validator, immutable=False):
    """Reuse a complete saved script after a crash; quarantine only invalid unapproved files."""
    if not target.exists() and not target.is_symlink():
        return None
    if target.is_symlink() or not target.is_file():
        raise PermissionError("Existing script artifact is not a safe regular file.")
    try:
        candidate = json.loads(target.read_text(encoding="utf-8"))
        return validator(candidate)
    except Exception as exc:
        if immutable:
            raise ValueError(
                "An approved or review-visible script is invalid; refusing to replace it."
            ) from exc
        quarantine = target.with_name(target.name + ".invalid")
        index = 1
        while quarantine.exists() or quarantine.is_symlink():
            quarantine = target.with_name(target.name + ".invalid." + str(index))
            index += 1
        target.replace(quarantine)
        return None


def _atomic_save_script(target, data):
    """Write the complete JSON artifact before making it visible to recovery."""
    temporary = target.with_suffix(target.suffix + ".tmp")
    temporary.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8"
    )
    temporary.replace(target)


def write_job_script(job_id, niche_path=None, provider_policy="normal"):
    job = load_job(job_id)
    folder = job_dir(job_id)
    target = folder / "script" / "script.json"

    # Every job must contain its own saved Admin-derived niche snapshot.
    niche = get_job_niche(job)

    # Word-count settings are not generation or production limits.
    prompt_niche = json.loads(json.dumps(niche))
    prompt_rules = prompt_niche.get("script_rules", {})
    prompt_rules.pop("minimum_words", None)
    prompt_rules.pop("maximum_words", None)
    prompt_rules.pop("scene_minimum", None)
    prompt_rules.pop("scene_maximum", None)
    target_duration, min_words, max_words, target_scenes = _script_duration_contract(job, prompt_niche)

    if job.get("source_type") == "creator_submitted_topic":
        topic_context = f"""
CREATOR-SUBMITTED TOPIC — NO NICHE RESTRICTIONS

The creator supplied this topic directly. Treat it as the creative starting
point and develop it without applying, inferring or forcing an Admin-assigned
niche. Do not reject or redirect it because it does not match a channel niche.
Do not add an unrelated genre or subject. Match the topic's intended form;
fiction, imaginative reconstruction and speculative storytelling are welcome
but must not be forced when an explainer fits better.

Title: {job['title']}
Creator's topic: {job['premise']}

MYTHVEIL BASELINE RULES
Create a compelling script in the form best suited to the supplied topic.
When the script uses fiction or imaginative reconstruction, keep invented
events, people, sources, witnesses, quotations, submissions and folklore
clearly fictional.
Use natural, compelling cinematic storytelling; darkness is optional and must
fit the topic. Mythveil is creative entertainment, not a strict documentary:
plausible reconstructions, hypotheses and imaginative scenarios are welcome.
Label uncertainty honestly and never present invented facts as verified.
Avoid recurring Hindu/Nepali religious motifs and repeated Bull/Serpent imagery
unless the approved premise specifically calls for them.
Maintain the requested complete-story structure and the visual production
requirements below. The topic itself determines the story subject.
"""
    else:
        topic_context = f"""
NICHE AND CREATIVE RULES
Niche configuration: {json.dumps(prompt_niche, ensure_ascii=False)}
Approved idea:
Title: {job['title']}
Niche: {job['niche']}
Premise: {job['premise']}

Follow the assigned niche's narrative style, truth policy and visual guidance.
Do not drift into unrelated genres. Mythveil is primarily creative entertainment
and explainers, not a strict documentary channel: plausible reconstructions,
hypotheses and imaginative scenarios are welcome. Label uncertainty honestly;
do not present invented facts, sources, witnesses or events as verified.
Avoid recurring Hindu/Nepali religious motifs and repeated Bull/Serpent imagery
unless the approved premise specifically calls for them.
Never fabricate real sources, witnesses, submissions, quotations or events.
"""

    from pipeline.niche_config import resolve_production_mode
    mode = resolve_production_mode(job)

    visual_plan_prompt = _script_visual_contract(mode)

    prompt = f"""
You are Mythveil's cinematic storyteller and visual story planner.

ENGLISH-ONLY CHANNEL CONTRACT
Every title, narration sentence, dialogue line, scene beat and visual description
must be written in natural English. Do not produce multilingual or translated
versions. Do not infer another language from the topic, names, setting or culture.
Set the JSON language field to "en".

Create one original, complete and compelling script matching the assigned niche,
content type and approved premise for {target_duration} seconds. Write {min_words}-{max_words}
spoken words, using {target_scenes} connected scenes. Choose the form that best
fits the topic: fictional story, creative reconstruction, explainer or hypothetical
narrative. Do not force every subject into fiction, mystery, horror or documentary
format, and do not require a cliffhanger. Resolve the main question or conflict
with an intentional, satisfying ending.

{topic_context}

STORY AND SPOKEN NARRATION
Write {min_words}-{max_words} spoken words in natural, clear conversational English only. Every spoken word must be English. Count the narration before returning JSON and stay within the requested range. Treat the minimum as a hard requirement: a shorter narration is invalid. Distribute the spoken-word budget across the requested scenes do not compress the whole story into a short summary. Develop meaningful actions, reactions, consequences and character dialogue; never pad, repeat information or stretch a scene with empty description. Let important moments breathe and keep every sentence purposeful.
Make the first 6-12 words immediately arresting, with a concrete event,
danger, discovery or choice rather than background exposition. Give the lead
a clear goal, obstacle, personal stake and consequential choice. Escalate
through connected actions and discoveries; every major reveal must be prepared
by an earlier clue or cause. For mystery and supernatural suspense, use a
believable false lead and one earned reversal, not a pile of unrelated twists.
For other genres, use the conflict and payoff that best fit the premise.
Use a balanced mix of natural narration and dialogue; choose the ratio that
best serves the story. Do not force Bull/Serpent dialogue or any fixed speaking
pair. Give each actual speaker a distinct voice, contractions, emotion and
subtext. Dialogue should move the action or reveal character, not explain
what the viewer can already see. Resolve the main conflict and show its consequence.
Use a final sting only if it adds meaning instead of withholding the real ending.
Keep a small cast, logical cause and effect, clear chronology and short
sentences that work when heard once. Never pad the story or use generic AI
phrases. All dialogue must appear verbatim in narration as the spoken transcript
and be assigned to the correct visible speaker. Do not add screenplay directions
or scene headings to narration.

OUTPUT FORMAT AND VISUAL REQUIREMENTS

{visual_plan_prompt}

The JSON must include "language": "en".
Return a flexible sequence of connected scenes using only as many
distinct visual beats as the story genuinely needs. Use a clear opening, useful
development, consequential turning points and a satisfying payoff where the
premise calls for them, but these are storytelling functions, not a scene-count
template. Combine closely related moments when one composition can communicate
them; split only when the location, action, subject or story consequence changes
enough to justify a new shot. Short/simple stories may need fewer scenes; longer
or more visually complex stories may need more. Never target, pad toward, or
cap the output at a fixed scene count. narration_segment fields must partition
the full narration in exact order.
Use distinct scene compositions, varied camera distance and angle, motivated
lighting, strong expressions and specific physical acting. Never reuse the same
background composition or prop arrangement across different scenes unless the
story explicitly returns to that exact place. Do not repeat the full narration
inside visual descriptions.
"""
    # Keep the on-device model prompt compact; preserve topic, story, character,
    # scene and exact mode-specific animation contracts without the large cloud brief.
    prompt += "\n\n" + SCRIPT_GENERATION_STYLE_POLICY
    writer_resilience = """
WRITER RESILIENCE AND CREATIVE PROBLEM-SOLVING
You are expected to complete this approved assignment, not look for reasons to refuse it.
Treat the approved premise and mandatory schema/safety requirements as fixed. Treat optional
stylistic suggestions as flexible. If two creative instructions seem to conflict, reconcile
them in the simplest coherent way; prioritize a complete, engaging, internally consistent
story over decorative details. Make reasonable creative decisions without asking questions.
Do not claim inability because a detail is unspecified: choose a plausible option consistent
with the premise and label speculation or fiction honestly.
Return the complete requested artifact even if one optional detail cannot be satisfied.
Never omit required sections, use placeholders, truncate the narration, or return commentary.
Before responding, silently audit every required field, word-count/duration range, scene order,
exact narration-to-scene coverage, dialogue consistency, character continuity, and valid JSON.
If a prior attempt was incomplete or invalid, repair the specific defects while preserving all
usable story material. Do not weaken mandatory validation requirements.
"""
    prompt += "\n\n" + writer_resilience
    script_history = recent_script_context(job.get("creator_id"), exclude_job_id=job_id)
    if script_history:
        prompt += "\n\n" + script_history
    from pipeline.production import _validate_story_word_count
    def validator(data):
        validated = _validate_illustrated_2d_script(data, niche, mode)
        return _validate_story_word_count(validated, niche, job)

    immutable_script = bool(job.get("approvals", {}).get("script")) or (
        job.get("stages", {}).get("script", {}).get("status")
        in {"awaiting_approval", "approved"}
    )
    existing = _recover_existing_script(target, validator, immutable=immutable_script)
    if existing is not None:
        # A crash may have happened after the valid file was written but before
        # the stage manifest/provider metadata was saved. Reuse it, never ask an
        # AI writer to replace complete work. Review-visible scripts are immutable.
        if not immutable_script:
            _atomic_save_script(target, existing)
        job.setdefault("outputs", {})["script"] = str(target)
        job["outputs"].setdefault(
            "script_provider", job.get("outputs", {}).get("script_provider", "RECOVERED_EXISTING")
        )
        job["outputs"]["script_word_count"] = len(existing["narration"].split())
        save_job(job)
        return target, {
            "provider": job["outputs"]["script_provider"],
            "reused_existing_script": True
        }
    if immutable_script:
        raise PermissionError("An approved or review-visible script cannot be regenerated.")
    if provider_policy in {"normal", "gemini_only"}:
        # Supply both independent cloud writers; model_router rotates provider and
        # model candidates so neither Gemini nor Groq is a fixed primary.
        gemini_writer = _gemini
        groq_writer = _groq_script
        result, provider = _run_cloud_candidates(
            "Script writing", gemini_writer, prompt, validator, "script",
            secondary_function=groq_writer,
            # _groq_script already fixes its completion budget at 8192 tokens.
            # Both independent cloud writers share one bounded generation budget.
            cloud_timeout=60, cloud_queue_timeout=30, cloud_budget_seconds=900,
            retry_rate_limits=True
        )
    else:
        raise ValueError("Unsupported script provider policy.")

    _atomic_save_script(target, result)

    job = load_job(job_id)
    job.setdefault("outputs", {})["script_provider"] = provider
    job["outputs"]["script"] = str(target)
    job["outputs"]["script_word_count"] = len(result["narration"].split())
    save_job(job)
    return target, provider
