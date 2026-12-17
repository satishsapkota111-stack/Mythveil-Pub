import base64
import fcntl
import hashlib
import json
import os
import re
import subprocess
import urllib.request
import unicodedata
from pathlib import Path

from pipeline.state import load_job, save_job, set_stage, fail_job, job_dir
from pipeline.niche_config import get_job_niche


from model_queue import model_queue_lock

NARRATION_SPEED_FACTOR = 1.05
AUDIO_TIMELINE_SCHEMA_VERSION = 3

def _shared_model_lock(provider, model, queue_timeout=None):
    """Use the same fair FIFO queue for shared media model work."""
    key = "media:" + str(provider).lower() + ":" + str(model)
    return model_queue_lock(key, timeout=queue_timeout) if queue_timeout is not None else model_queue_lock(key)


def _has_spoken_content(text):
    """Return true only when a fragment contains a letter or number to speak."""
    return any(character.isalnum() for character in str(text))


def _character_voice_effects(speaker_id):
    """Stable, restrained pitch/speed variation for each character identity."""
    # Keep every character's tempo at or above natural speed; sub-1.0
    # atempo stretches speech and can sound sluggish or granular on short lines.
    presets = (
        (0.97, 1.02), (0.985, 1.03), (1.00, 1.04),
        (1.015, 1.04), (1.03, 1.05), (1.04, 1.06),
    )
    digest = hashlib.sha256(str(speaker_id).encode("utf-8")).digest()
    pitch_ratio, speed_factor = presets[int.from_bytes(digest[:4], "big") % len(presets)]
    return {"pitch_ratio": pitch_ratio, "speed_factor": speed_factor}


def _speech_filter_chain(speaker_id):
    """Pitch-shift via sample-rate conversion, then compensate tempo to isolate pitch."""
    if not speaker_id:
        return (
            "aresample=22050,"
            f"atempo={NARRATION_SPEED_FACTOR:.4f}"
        ), None
    effects = _character_voice_effects(speaker_id)
    pitch = effects["pitch_ratio"]
    tempo = effects["speed_factor"] / pitch
    filters = (
        f"asetrate=22050*{pitch:.5f},"
        "aresample=22050,"
        f"atempo={tempo:.5f}"
    )
    return filters, effects


def _narrator_segment(sentence, narrator, scene_index):
    """Build a Phonon narrator segment with no provider-specific model override."""
    return (str(sentence).strip(), narrator, None, None, scene_index)


def _normalise_spoken_match(value):
    """Normalize typography and whitespace while retaining source character offsets."""
    output = []
    source_offsets = []
    previous_space = False
    punctuation = {
        "\u2018": "'", "\u2019": "'", "\u02bc": "'", "\u0060": "'",
        "\u2010": "-", "\u2011": "-", "\u2012": "-", "\u2013": "-",
        "\u2014": "-", "\u2212": "-",
    }
    for index, character in enumerate(str(value)):
        normalized = unicodedata.normalize("NFKC", character).casefold()
        for item in normalized:
            item = punctuation.get(item, item)
            if item.isspace():
                if not previous_space:
                    output.append(" ")
                    source_offsets.append(index)
                previous_space = True
                continue
            output.append(item)
            source_offsets.append(index)
            previous_space = False
    while output and output[0] == " ":
        output.pop(0)
        source_offsets.pop(0)
    while output and output[-1] == " ":
        output.pop()
        source_offsets.pop()
    return "".join(output), source_offsets


def _find_spoken_text_span(transcript, spoken_text, cursor=0):
    """Match dialogue by ordered words, ignoring harmless punctuation and spacing."""
    normalized_transcript, offsets = _normalise_spoken_match(transcript)
    normalized_spoken, _ = _normalise_spoken_match(spoken_text)
    transcript_tokens = list(re.finditer(r"[\w]+(?:'[\w]+)*", normalized_transcript))
    spoken_tokens = re.findall(r"[\w]+(?:'[\w]+)*", normalized_spoken)
    if not spoken_tokens:
        return None
    for start in range(len(transcript_tokens) - len(spoken_tokens) + 1):
        first = transcript_tokens[start]
        if offsets[first.start()] < cursor:
            continue
        candidate = transcript_tokens[start:start + len(spoken_tokens)]
        if [token.group(0) for token in candidate] == spoken_tokens:
            end = offsets[candidate[-1].end() - 1] + 1
            # Retain adjacent sentence punctuation and closing quotation marks
            # so Phonon receives the authored delivery cues.
            while (
                end < len(transcript)
                and not transcript[end].isspace()
                and not transcript[end].isalnum()
                and transcript[end] != "_"
            ):
                end += 1
            return offsets[first.start()], end
    return None


def _validated_dialogue_lines(scene, scene_number=1):
    """Validate optional scene dialogue before audio or animation consumes it."""
    if not isinstance(scene, dict):
        raise ValueError(f"Scene {scene_number} must be an object.")
    dialogue = scene.get("dialogue")
    # Dialogue is optional. Treat an omitted or explicit null value as no
    # character dialogue so recovery can still narrate the scene normally.
    if dialogue is None:
        return []
    if not isinstance(dialogue, list):
        raise ValueError(f"Scene {scene_number} dialogue must be a list.")

    visual = scene.get("visual")
    characters = visual.get("characters", []) if isinstance(visual, dict) else []
    if not isinstance(characters, list):
        raise ValueError(f"Scene {scene_number} visual characters must be a list.")
    char_map = {}
    for character in characters:
        if not isinstance(character, dict):
            if dialogue:
                raise ValueError(f"Scene {scene_number} contains an invalid character record.")
            continue
        character_id = str(character.get("character_id", "")).strip()
        if not character_id:
            continue
        if character_id in char_map:
            raise ValueError(
                f"Scene {scene_number} has duplicate character ID '{character_id}'."
            )
        char_map[character_id] = character

    segment = scene.get("narration_segment", "")
    if not isinstance(segment, str):
        raise ValueError(f"Scene {scene_number} narration segment must be text.")
    cursor = 0
    for line_number, line in enumerate(dialogue, 1):
        label = f"Scene {scene_number} dialogue line {line_number}"
        if not isinstance(line, dict):
            raise ValueError(label + " must be an object.")
        speaker_id = str(line.get("speaker_id", "")).strip()
        if not speaker_id:
            raise ValueError(label + " has no speaker ID.")
        character = char_map.get(speaker_id)
        if character is None:
            raise ValueError(label + f" references unknown speaker '{speaker_id}'.")
        voice_profile = str(character.get("voice_profile", "")).strip().casefold()
        if voice_profile not in ("female", "male"):
            raise ValueError(
                label + f" speaker '{speaker_id}' has no valid female/male voice profile."
            )
        spoken_text = line.get("text")
        if not isinstance(spoken_text, str) or not spoken_text.strip():
            raise ValueError(label + " has no valid spoken text.")
        spoken_text = spoken_text.strip()
        if not _has_spoken_content(spoken_text):
            raise ValueError(label + " contains no speakable words.")
        match = _find_spoken_text_span(segment, spoken_text, cursor)
        if not match:
            raise ValueError(
                label + " cannot be located in transcript order."
            )
        cursor = match[1]
    return dialogue


def _validate_story_word_count(data, niche, job=None):
    """Enforce the narration budget from the explicit job duration contract."""
    from pipeline.niche_config import resolve_target_duration, narration_word_range
    target = resolve_target_duration(job or {}, niche)
    minimum, maximum = narration_word_range(target, job)
    count = len(str(data.get("narration", "")).split())
    if not minimum <= count <= maximum:
        raise ValueError(
            f"A {target}-second Mythveil story must contain {minimum}-{maximum} spoken words; "
            + "received " + str(count) + ". Refusing an incorrectly sized script."
        )
    return data


def read_script(job_id):
    folder = job_dir(job_id)
    path = folder / "script" / "script.json"
    if not path.is_file():
        raise FileNotFoundError("Missing script.json in this job's script folder.")

    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("schema_version") != 1:
        raise ValueError("Unsupported script schema.")
    if not isinstance(data.get("title"), str) or not data["title"].strip():
        raise ValueError("Script title is missing.")
    if not isinstance(data.get("narration"), str):
        raise ValueError("Narration is missing.")

    if not data["narration"].strip():
        raise ValueError("Narration is empty.")
    language = str(data.get("language", "en")).strip().lower()
    if language not in {"en", "en-us", "en-gb", "english"}:
        raise ValueError("Mythveil scripts must be written in English only.")

    scenes = data.get("scenes")
    if not isinstance(scenes, list) or not scenes:
        raise ValueError("Script must contain at least one visual scene.")

    job = load_job(job_id)

    for number, scene in enumerate(scenes, 1):
        if not isinstance(scene, dict):
            raise ValueError(f"Scene {number} must be an object.")
        if not str(scene.get("beat", "")).strip():
            raise ValueError(f"Scene {number} has no beat.")

        from pipeline.niche_config import resolve_production_mode
        mode = resolve_production_mode(job)
        if not isinstance(scene.get("visual"), dict) or not scene["visual"]:
            raise ValueError(f"Scene {number} has no structured visual directions.")
        scene["dialogue"] = _validated_dialogue_lines(scene, number)

    segmented = [
        str(scene.get("narration_segment", "")).strip()
        for scene in scenes
    ]
    if any(segmented):
        if not all(segmented):
            raise ValueError("Every scene must have a narration segment.")
        script_tokens = re.findall(r"\w+", data["narration"].casefold())
        scene_tokens = re.findall(r"\w+", " ".join(segmented).casefold())
        if script_tokens != scene_tokens:
            raise ValueError("Scene narration segments do not match the full narration.")

    return data



def validate_script(job_id):
    data = read_script(job_id)
    folder = job_dir(job_id)
    data["title"] = data["title"].strip()
    data["narration"] = re.sub(r"\s+", " ", data["narration"]).strip()

    job = load_job(job_id)
    niche = get_job_niche(job)
    _validate_story_word_count(data, niche, job)
    labels = niche.get("script_rules", {}).get("content_type_labels", {})
    data["fiction_label"] = labels.get(job.get("content_type"), job.get("content_type"))

    path = folder / "script" / "script.json"
    path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8"
    )

    job = load_job(job_id)
    job["outputs"]["script"] = str(path)
    job["outputs"]["narration_word_count"] = len(data["narration"].split())
    job["outputs"]["script_review_delivery_status"] = "pending"
    save_job(job)
    set_stage(job_id, "script", "complete", "Script package validated.")
    return data


class CloudflareDailyQuotaExhausted(RuntimeError):
    pass


def _cloudflare_daily_quota_exhausted(raw):
    try:
        payload = json.loads(raw.decode("utf-8"))
    except Exception:
        return False

    errors = payload.get("errors", [])
    if not isinstance(errors, list):
        errors = []

    if isinstance(payload.get("error"), dict):
        errors.append(payload["error"])

    for error in errors:
        if not isinstance(error, dict):
            continue

        code = str(error.get("code", "")).strip()
        message = str(error.get("message", "")).casefold()

        if code == "3036":
            return True

        daily = "daily" in message
        quota = any(word in message for word in (
            "quota", "allocation", "neuron", "limit"
        ))
        exhausted = any(word in message for word in (
            "exhaust", "reached", "exceeded", "depleted"
        ))

        if daily and quota and exhausted:
            return True

    return False


def _cloudflare_image_response(response):
    import io
    from PIL import Image

    content_type = response.headers.get("Content-Type", "").lower()
    raw = response.read()

    if not raw:
        raise RuntimeError("Cloudflare returned an empty response.")

    if content_type.startswith("image/") or raw.startswith(
        (b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"RIFF")
    ):
        image_data = raw
    else:
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception:
            raise RuntimeError(
                "Cloudflare returned neither a recognized image nor valid JSON."
            )

        if not payload.get("success"):
            if _cloudflare_daily_quota_exhausted(raw):
                raise CloudflareDailyQuotaExhausted(
                    "Cloudflare daily free allocation is exhausted."
                )
            details = payload.get("errors", [])
            raise RuntimeError(
                "Cloudflare image request was unsuccessful: "
                + json.dumps(details, ensure_ascii=False)[:500]
            )

        encoded = payload.get("result", {}).get("image")
        if not encoded:
            raise RuntimeError("Cloudflare response contained no image data.")

        if encoded.startswith("data:image/") and "," in encoded:
            encoded = encoded.split(",", 1)[1]

        try:
            image_data = base64.b64decode(encoded, validate=True)
        except Exception:
            raise RuntimeError("Cloudflare image data was not valid base64.")

    try:
        with Image.open(io.BytesIO(image_data)) as check:
            check.verify()

        with Image.open(io.BytesIO(image_data)) as original:
            if original.width < 64 or original.height < 64:
                raise RuntimeError("Cloudflare image dimensions are too small.")
            image = original.convert(
                "RGBA" if "A" in original.getbands() else "RGB"
            )
            output = io.BytesIO()
            image.save(output, format="PNG")
            png_data = output.getvalue()
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(
            "Cloudflare returned invalid or unsupported image data: "
            + type(exc).__name__
        )

    if not png_data.startswith(bytes.fromhex("89504e470d0a1a0a")):
        raise RuntimeError("Local PNG conversion failed.")

    return png_data


def _cloudflare_multipart(prompt, width=1024, height=1536):
    """Build a valid multipart/form-data request for FLUX.2 Klein."""
    boundary = "MythveilBoundary7MA4YWxkTrZu0gW"
    fields = {
        "prompt": prompt,
        "width": str(width),
        "height": str(height),
    }
    chunks = []
    for name, value in fields.items():
        chunks.extend([
            ("--" + boundary + "\r\n").encode(),
            ('Content-Disposition: form-data; name="' + name + '"\r\n\r\n').encode(),
            value.encode("utf-8"),
            b"\r\n",
        ])
    chunks.append(("--" + boundary + "--\r\n").encode())
    return b"".join(chunks), "multipart/form-data; boundary=" + boundary

def _ovh_generate_image(prompt, access_token=None, timeout_seconds=180):
    import fcntl
    import io
    import time
    import urllib.error
    from PIL import Image

    endpoint = (
        "https://stable-diffusion-xl.endpoints.kepler.ai.cloud.ovh.net/"
        "api/text2image"
    )

    runtime = Path.home() / "Mythveil" / "runtime"
    runtime.mkdir(parents=True, exist_ok=True)
    lock_path = runtime / "ovh_sdxl_anonymous.lock"

    payload = {
        "prompt": prompt,
        "negative_prompt": (
            "text, letters, words, captions, subtitles, logos, "
            "watermarks, borders, split screens, collage, blurry, "
            "low quality, distorted anatomy"
        ),
    }

    body = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        endpoint,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/octet-stream",
            **({"Authorization": "Bearer " + str(access_token).strip()}
               if access_token else {}),
        },
        method="POST",
    )

    # Shared lock serializes anonymous OVH requests across local creators.
    # A 31-second interval stays below the documented 2 requests/minute.
    with lock_path.open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

        lock.seek(0)
        previous = lock.read().strip()
        try:
            previous_time = float(previous) if previous else 0.0
        except ValueError:
            previous_time = 0.0

        wait = 31.0 - (time.time() - previous_time)
        if wait > 0:
            print(
                "OVH anonymous rate limit: waiting "
                + str(round(wait))
                + " seconds."
            )
            time.sleep(wait)

        # Record request start, including failed requests.
        lock.seek(0)
        lock.truncate()
        lock.write(str(time.time()))
        lock.flush()

        try:
            with urllib.request.urlopen(
                request, timeout=max(30, min(240, int(timeout_seconds)))
            ) as response:
                raw = response.read()
                content_type = response.headers.get(
                    "Content-Type", ""
                ).lower()
        except urllib.error.HTTPError as exc:
            details = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                "OVH image API HTTP "
                + str(exc.code)
                + ": "
                + details[:500]
            ) from exc
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    if not raw:
        raise RuntimeError("OVH returned an empty image response.")

    if not content_type.startswith("image/"):
        raise RuntimeError(
            "OVH did not return an image. Content-Type: "
            + content_type
        )

    try:
        with Image.open(io.BytesIO(raw)) as check:
            check.verify()

        with Image.open(io.BytesIO(raw)) as original:
            if original.width < 64 or original.height < 64:
                raise RuntimeError("OVH image dimensions are too small.")

            image = original.convert("RGB")
            output = io.BytesIO()
            image.save(output, format="PNG")
            png_data = output.getvalue()

    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(
            "OVH returned invalid image data: " + type(exc).__name__
        ) from exc

    if not png_data.startswith(bytes.fromhex("89504e470d0a1a0a")):
        raise RuntimeError("OVH image conversion to PNG failed.")

    return png_data



def _prepare_scene_image(image_data, target, original_target):
    """Preserve the source and prepare a sharpened 2x vertical video image."""
    import io
    from PIL import Image, ImageEnhance, ImageFilter

    with Image.open(io.BytesIO(image_data)) as opened:
        source = opened.convert("RGB")

    original_target.parent.mkdir(parents=True, exist_ok=True)
    source.save(original_target, format="PNG", optimize=True)

    output_width, output_height = 2048, 3640
    source_width, source_height = source.size
    fit_ratio = min(output_width / source_width, output_height / source_height)
    foreground_size = (
        max(1, round(source_width * fit_ratio)),
        max(1, round(source_height * fit_ratio))
    )
    foreground = source.resize(foreground_size, Image.Resampling.LANCZOS)
    foreground = foreground.filter(
        ImageFilter.UnsharpMask(radius=2.0, percent=125, threshold=3)
    )

    cover_ratio = max(output_width / source_width, output_height / source_height)
    background_size = (
        max(output_width, round(source_width * cover_ratio)),
        max(output_height, round(source_height * cover_ratio))
    )
    background = source.resize(background_size, Image.Resampling.LANCZOS)
    left = (background.width - output_width) // 2
    top = (background.height - output_height) // 2
    background = background.crop((
        left, top, left + output_width, top + output_height
    ))
    background = background.filter(ImageFilter.GaussianBlur(radius=42))
    background = ImageEnhance.Brightness(background).enhance(0.48)

    x = (output_width - foreground.width) // 2
    y = (output_height - foreground.height) // 2
    background.paste(foreground, (x, y))

    target.parent.mkdir(parents=True, exist_ok=True)
    background.save(target, format="PNG", optimize=True)
    return target



def _valid_png(path, expected_size=None):
    """Validate an existing scene PNG before Guardian reuses it."""
    if Path(path).is_symlink() or not Path(path).is_file() or Path(path).stat().st_size < 1024:
        return False
    try:
        from PIL import Image
        with Image.open(path) as image:
            image.verify()
        with Image.open(path) as image:
            return (
                image.format == "PNG"
                and (expected_size is None or image.size == expected_size)
            )
    except Exception:
        return False


def _quarantine_partial_artifact(path):
    """Preserve an invalid partial artifact instead of deleting or overwriting it."""
    path = Path(path)
    if path.is_symlink():
        raise PermissionError("A recovery artifact is a symbolic link; refusing to move it.")
    if not path.exists():
        return None
    quarantine = path.parent / "recovery_quarantine"
    if quarantine.is_symlink():
        raise PermissionError("The recovery quarantine path is unsafe.")
    quarantine.mkdir(parents=True, exist_ok=True)
    destination = quarantine / (path.name + ".recovery")
    suffix = 1
    while destination.exists() or destination.is_symlink():
        destination = quarantine / (path.name + ".recovery." + str(suffix))
        suffix += 1
    os.replace(path, destination)
    return destination


def _reserve_cloudflare_image_budget(neurons=200):
    """Keep fallback image inference below a conservative share of the free daily quota."""
    import fcntl
    import time

    runtime = Path.home() / "Mythveil" / "runtime"
    runtime.mkdir(parents=True, exist_ok=True)
    lock_path = runtime / "cloudflare_image_budget.lock"
    usage_path = runtime / "cloudflare_image_budget.json"
    today = time.strftime("%Y-%m-%d", time.gmtime())
    with lock_path.open("a+", encoding="utf-8") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            usage = json.loads(usage_path.read_text(encoding="utf-8")) if usage_path.is_file() else {}
        except (OSError, ValueError, json.JSONDecodeError):
            usage = {}
        used = int(usage.get("date") == today and usage.get("reserved_neurons", 0) or 0)
        limit = 4000
        if used + int(neurons) > limit:
            raise RuntimeError(
                "Cloudflare fallback paused at Mythveil's conservative 4,000-neuron "
                "daily reservation ceiling; other usage on the same Cloudflare account "
                "shares the published free allocation."
            )
        updated = {"date": today, "reserved_neurons": used + int(neurons),
                   "daily_guard_neurons": limit}
        temporary = usage_path.with_name(usage_path.name + ".tmp")
        temporary.write_text(json.dumps(updated, sort_keys=True) + "\n", encoding="utf-8")
        temporary.replace(usage_path)
        fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _cloudflare_generate_image(prompt, account, token, model):
    body, content_type = _cloudflare_multipart(prompt, width=1024, height=1536)
    endpoint = (
        "https://api.cloudflare.com/client/v4/accounts/"
        + account + "/ai/run/" + model
    )
    request = urllib.request.Request(
        endpoint, data=body,
        headers={
            "Authorization": "Bearer " + token,
            "Content-Type": content_type,
            "Accept": "image/png, application/json",
        },
        method="POST",
    )
    with _shared_model_lock("cloudflare", model):
        with urllib.request.urlopen(request, timeout=120) as response:
            return _cloudflare_image_response(response)


def generate_images(job_id):
    """Generate background artwork for Cf; An scenes are rendered natively by Stickmen."""
    job = load_job(job_id)
    from pipeline.niche_config import resolve_production_mode
    from production_modes import CF, AN
    from config.credentials import get_secret

    production_mode = resolve_production_mode(job)
    if production_mode == AN:
        raise PermissionError("An uses the Stickmen renderer and does not generate scene-artwork plates.")
    if production_mode != CF:
        raise PermissionError("Only Cf uses the scene-artwork image stage.")

    def secret(*names):
        for name in names:
            try:
                value = get_secret(name)
            except Exception:
                value = None
            if value:
                return str(value).strip()
        return ""

    account = secret("cloudflare_account")
    cloudflare_token = secret("cloudflare_token")
    ovh_token = (
        os.environ.get("OVH_AI_ENDPOINTS_ACCESS_TOKEN", "").strip()
        or secret("ovh_ai_endpoints_access_token", "ovh_ai_token")
    )
    model = os.environ.get(
        "MYTHVEIL_IMAGE_MODEL",
        "@cf/black-forest-labs/flux-2-klein-4b"
    ).strip()
    cloudflare_ready = (
        bool(re.fullmatch(r"[a-fA-F0-9]{32}", account))
        and bool(cloudflare_token)
        and model.startswith("@cf/")
    )

    script = read_script(job_id)
    scenes = script.get("scenes")
    if not isinstance(scenes, list) or not scenes:
        raise ValueError("Approved script contains no scenes for artwork generation.")
    folder = job_dir(job_id) / "images"
    folder.mkdir(exist_ok=True)

    outputs = []
    used_providers = []
    artwork_contract = (
        "an_environment_only_plate_v1" if production_mode == AN
        else "cf_scene_artwork_v1"
    )

    def cache_matches_contract(path):
        if production_mode != AN:
            return True
        metadata = path.with_suffix(path.suffix + ".contract.json")
        try:
            record = json.loads(metadata.read_text(encoding="utf-8"))
            return record.get("contract") == artwork_contract
        except (OSError, ValueError, TypeError):
            return False

    def write_artwork_contract(path, scene_number):
        metadata = path.with_suffix(path.suffix + ".contract.json")
        temporary = metadata.with_name(metadata.name + ".tmp")
        temporary.write_text(json.dumps({
            "contract": artwork_contract,
            "scene_number": int(scene_number),
            "mode": production_mode,
        }, sort_keys=True) + "\n", encoding="utf-8")
        temporary.replace(metadata)

    set_stage(
        job_id, "images", "running",
        ("An scene artwork generation started: Cloudflare within its free-quota guard, "
         "with OVH free SDXL fallback; Stickmen will animate the plates."
         if production_mode == AN else
         "Cf scene artwork generation started: Cloudflare with OVH free SDXL fallback.")
    )

    provider_enabled = {
        "cloudflare": cloudflare_ready,
        "ovh": True,
    }
    try:
        for index, scene in enumerate(scenes, 1):
            target = folder / f"scene_{index:02d}.png"
            original_target = folder / "originals" / f"scene_{index:02d}.png"
            if target.exists() or target.is_symlink():
                if (_valid_png(target, (2048, 3640))
                        and cache_matches_contract(target)):
                    outputs.append(str(target))
                    used_providers.append("REUSED")
                    print("SCENE " + str(index) + ": reused validated completed image.")
                    continue
                _quarantine_partial_artifact(target)
                target.with_suffix(target.suffix + ".contract.json").unlink(missing_ok=True)
            if original_target.exists() or original_target.is_symlink():
                if _valid_png(original_target) and cache_matches_contract(original_target):
                    prepare = (
                        _prepare_scene_image
                    )
                    prepare(original_target.read_bytes(), target, original_target)
                    write_artwork_contract(target, index)
                    write_artwork_contract(original_target, index)
                    outputs.append(str(target))
                    used_providers.append("REUSED_SOURCE")
                    print("SCENE " + str(index) + ": resumed from preserved source image.")
                    continue
                _quarantine_partial_artifact(original_target)
                original_target.with_suffix(original_target.suffix + ".contract.json").unlink(missing_ok=True)

            visual = scene.get("visual")
            if not isinstance(visual, dict):
                raise ValueError("Scene " + str(index) + " has no structured visual direction.")
            props = visual.get("props", [])
            if not isinstance(props, list):
                props = []
            subject_specs = visual.get("subjects", [])
            if not isinstance(subject_specs, list):
                subject_specs = []
            subject_descriptions = [
                str(item.get("kind", "subject")) + ": "
                + str(item.get("description", item.get("story_role", "")))
                for item in subject_specs if isinstance(item, dict)
            ]
            character_specs = scene.get("characters", [])
            if not isinstance(character_specs, list):
                character_specs = []
            character_names = [
                str(item.get("name", item.get("id", "character")))
                for item in character_specs if isinstance(item, dict)
            ]
            context = [
                "Story: " + str(script.get("title", "")),
                "Genre: " + str(get_job_niche(load_job(job_id))),
                "Setting: " + str(visual.get("setting", "")),
                "Mood: " + str(visual.get("mood", "")),
                "Visible story beat: " + str(visual.get("action", scene.get("beat", ""))),
                "Exact story objects: " + ", ".join(str(x) for x in props[:8]),
                "Non-character scene subjects: " + "; ".join(subject_descriptions[:6]),
                "Cast rendered separately by Stickmen (do not draw): " + ", ".join(character_names[:6]),
                "Camera framing: " + str(visual.get("camera", "cinematic medium shot")),
            ]
            if production_mode == AN:
                camera_spec = visual.get("camera", {})
                if isinstance(camera_spec, str):
                    camera_spec = {"shot": camera_spec}
                if not isinstance(camera_spec, dict):
                    camera_spec = {}
                lighting_spec = visual.get("lighting", {})
                if not isinstance(lighting_spec, dict):
                    lighting_spec = {}
                camera_text = ", ".join(
                    str(camera_spec.get(key, ""))
                    for key in ("shot", "angle", "framing", "move")
                    if camera_spec.get(key)
                )
                lighting_text = ", ".join(
                    str(lighting_spec.get(key, ""))
                    for key in ("key", "fill", "rim", "atmosphere")
                    if lighting_spec.get(key)
                )
                # Stickmen owns every independently animated subject and prop.
                # Feed the image model only the clean environment plate; a
                # flattened animal/prop in the plate cannot be repositioned,
                # rigged or animated by Stickmen afterwards.
                prompt = (
                    "Create one original, richly illustrated cinematic ENVIRONMENT-ONLY "
                    "background plate for a vertical 9:16 animated documentary scene. "
                    "Setting: " + str(visual.get("setting", "")) +
                    ". Mood: " + str(visual.get("mood", "")) +
                    ". Camera direction: " + (camera_text or "motivated cinematic shot") +
                    ". Lighting direction: " + (lighting_text or str(visual.get("mood", "natural story lighting"))) +
                    ". Show the exact location, terrain, architecture, weather and distant "
                    "environmental depth with believable perspective and detailed materials. "
                    "Leave clear, uncluttered negative space in the foreground and middle "
                    "ground for separately animated Stickmen layers. ABSOLUTELY NO visible "
                    "characters, people, animals, birds, creatures, vehicles, tools, handheld "
                    "objects, story props, signs, symbols or focal subjects. Do not draw any "
                    "of the listed story subjects or props; Stickmen will create and animate "
                    "those as separate layers. No text, captions, logos, watermarks, borders, "
                    "panels, collages, random particles, floating dots or decorative motifs. "
                    "One coherent scene, one camera view, no subject silhouettes. "
                    "Keep essential environment detail inside the central portrait-safe area."
                )
            else:
                prompt = (
                    " ".join(context)
                    + ". Create one original, richly illustrated cinematic environment plate "
                    "for a vertical short-form animated story. This is a scene-specific image, "
                    "not a generic fantasy background. Show the exact setting and story objects "
                    "naturally integrated into one coherent location, with strong visual hierarchy, "
                    "foreground, middle-ground and distant depth, clear foreground, middle distance "
                    "and deep background, believable perspective, rich material detail, expressive "
                    "composition and polished feature-animation storybook art direction. Use a motivated "
                    "key light from the actual scene; default to clear warm daylight unless the story "
                    "explicitly says it is night or dark. Do not turn mystery or suspense alone into a "
                    "night scene. Avoid crushed blacks or monochrome blue-grey grading. Every scene must "
                    "have its own camera angle, distance and composition. Maintain only the continuity "
                    "the story requires when a location returns. Compose for a vertical 9:16 center crop: "
                    "keep every essential location feature and story object inside the central portrait-safe "
                    "area, especially when the provider returns a square image. Keep a readable central/lower "
                    "action area for separately animated story characters. Do not draw the named character "
                    "cast listed above; Stickmen renders those characters separately. Include only the "
                    "non-character scene subjects listed above, exactly once, and do not invent additional "
                    "people, animals or creatures. Include the listed objects only when they belong in this "
                    "beat; never add unrelated objects, creatures or decorative "
                    "fantasy symbols unless explicitly named in this scene. No text, lettering, captions, "
                    "logos, watermarks, borders, panels, collages, starfields, random white dots, floating "
                    "specks, random glowing dots, glitter, snow-like particles or repeated stock motifs. "
                    "One finished cinematic shot only."
                )

            failures = []
            image_data = None
            providers = ["cloudflare", "ovh"]
            for provider in providers:
                if not provider_enabled.get(provider, False):
                    continue
                try:
                    if provider == "ovh":
                        image_data = _ovh_generate_image(
                            prompt, access_token=ovh_token or None, timeout_seconds=180
                        )
                    else:
                        # FLUX.2 Klein 4B is held below a conservative 4,000-neuron
                        # local daily ceiling, leaving at least 6,000 of the published
                        # 10,000-neuron free allocation for other account usage.
                        _reserve_cloudflare_image_budget(200)
                        image_data = _cloudflare_generate_image(
                            prompt, account, cloudflare_token, model
                        )
                    if image_data:
                        print("SCENE " + str(index) + ": artwork generated by " + provider.upper() + ".")
                        break
                except Exception as exc:
                    failures.append(
                        provider.upper() + ": " + type(exc).__name__ + ": " + str(exc)[:260]
                    )
                    # Provider circuit-breaker: do not spend 7 x timeout on a
                    # provider that is unavailable for this job. The other free
                    # provider gets the remaining scenes.
                    provider_enabled[provider] = False
                    image_data = None
            if not image_data:
                raise RuntimeError(
                    "No authorized free image provider could generate scene "
                    + str(index) + ". " + " | ".join(failures)
                )

            prepare = _prepare_scene_image
            prepare(image_data, target, original_target)
            write_artwork_contract(target, index)
            write_artwork_contract(original_target, index)
            if not _valid_png(target, (2048, 3640)):
                raise RuntimeError("Prepared scene artwork failed PNG/dimension verification.")
            outputs.append(str(target))
            used_providers.append(provider.upper())

        job = load_job(job_id)
        job.setdefault("outputs", {})["images"] = outputs
        job["outputs"]["image_provider_policy"] = "cloudflare_free_budget_first_ovh_free_fallback"
        job["outputs"]["image_providers"] = [
            str(provider) for provider in used_providers
        ]
        save_job(job)
        summary = (
            str(len(outputs)) + " distinct scene artwork plates generated or safely resumed; "
            "An will import them as Stickmen image layers."
        )
        set_stage(job_id, "images", "complete", summary)
        return outputs
    except Exception as exc:
        fail_job(job_id, "images", f"{type(exc).__name__}: {exc}")
        raise


def _ordered_dialogue_spans(segment_text, dialogue, char_map, voice_selector=None):
    """Resolve each transcript line to its own voice and speaker identity."""
    voice_selector = voice_selector or (lambda character_id, profile: {
        "id": "phonon-31m-en", "role": "character", "model": None
    })
    if dialogue is None:
        dialogue = []
    if not isinstance(dialogue, list):
        raise ValueError("Scene dialogue must be a list.")
    if not isinstance(char_map, dict):
        raise ValueError("Scene character registry is invalid.")
    spans = []
    voice_ids = {}
    cursor = 0
    for line_number, line in enumerate(dialogue, 1):
        label = "Dialogue line " + str(line_number)
        if not isinstance(line, dict):
            raise ValueError(label + " must be an object.")
        speaker_id = str(line.get("speaker_id", "")).strip()
        if not speaker_id:
            raise ValueError(label + " has no speaker ID.")
        character = char_map.get(speaker_id)
        if not isinstance(character, dict):
            raise ValueError("Dialogue speaker is not present in the scene.")
        profile = str(character.get("voice_profile", "")).strip().casefold()
        if profile not in ("female", "male"):
            raise ValueError(
                label + f" speaker '{speaker_id}' has no valid female/male voice profile."
            )
        spoken_value = line.get("text")
        if not isinstance(spoken_value, str) or not spoken_value.strip():
            raise ValueError(label + " has no valid spoken text.")
        spoken_text = spoken_value.strip()
        if not _has_spoken_content(spoken_text):
            raise ValueError(label + " contains no speakable words.")
        match = _find_spoken_text_span(segment_text, spoken_text, cursor)
        if not match:
            raise ValueError(
                label + " speaker '" + speaker_id
                + "' text could not be matched to the scene narration in order."
            )
        try:
            voice = voice_selector(speaker_id, profile)
        except Exception as exc:
            raise RuntimeError(
                label + " speaker '" + speaker_id + "' voice resolution failed: "
                + type(exc).__name__ + ": " + str(exc)
            ) from exc
        if not isinstance(voice, dict) or not voice.get("id"):
            raise ValueError(label + " could not resolve a character voice.")
        spans.append((match[0], match[1], voice, speaker_id))
        voice_ids[speaker_id] = voice["id"]
        cursor = match[1]
    return spans, voice_ids


def _spoken_pause_seconds(text, current_role, next_role):
    """Keep dialogue lively while retaining clear punctuation and speaker turns."""
    spoken = str(text).rstrip()
    if spoken.endswith(("?", "!")):
        pause = 0.38
    elif spoken.endswith((".", "…")):
        pause = 0.30
    elif spoken.endswith((",",)):
        pause = 0.16
    elif spoken.endswith((";", ":")):
        pause = 0.22
    else:
        pause = 0.20
    if next_role and next_role != current_role:
        pause = max(pause, 0.44)
    return pause


def _run_audio_ffmpeg(command, stage, timeout, segment_index=None):
    """Capture FFmpeg diagnostics so audio-stage failures retain their real cause."""
    try:
        result = subprocess.run(
            command, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            check=False, timeout=timeout
        )
    except subprocess.TimeoutExpired as exc:
        detail = exc.stderr or exc.stdout or ""
        if isinstance(detail, bytes):
            detail = detail.decode("utf-8", errors="replace")
        context = ", segment=" + str(segment_index) if segment_index is not None else ""
        raise RuntimeError(
            "FFmpeg " + stage + " timed out after " + str(timeout) + "s"
            + context + ": " + str(detail).strip()[-1200:]
        ) from exc
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()[-1200:]
        context = ", segment=" + str(segment_index) if segment_index is not None else ""
        raise RuntimeError(
            "FFmpeg " + stage + " failed" + context
            + ", exit=" + str(result.returncode) + ": " + detail
        )
    return result




def _phonon_runtime():
    """Return the pinned, locally cached Phonon runtime and English checkpoint."""
    state = Path.home() / ".cache" / "mythveil-agent" / "phonon-cpu-probe"
    binary = state / "install" / "bin" / "ptts"
    model = state / "checkpoint-92741c5b"
    required = ("config.json", "tokenizer.json", "default-voice.safetensors", "model.q8.gguf")
    if (
        not binary.is_file() or not os.access(binary, os.X_OK)
        or any(not (model / name).is_file() for name in required)
    ):
        return None
    return binary, model


def _phonon_sentence_to_wav(sentence, output, queue_timeout=900, timeout=1200):
    """Generate one English sentence with the tested local Phonon 31M q8 model."""
    runtime = _phonon_runtime()
    if not runtime:
        raise RuntimeError("Phonon runtime/checkpoint is not installed or language is not English.")
    binary, model = runtime
    output = Path(output)
    env = os.environ.copy()
    env["HF_HUB_OFFLINE"] = "1"
    threads = max(1, min(4, int(env.get("MYTHVEIL_PHONON_THREADS", "2"))))
    with _shared_model_lock("phonon", "gradium-phonon-31m-en-q8", queue_timeout=queue_timeout):
        result = subprocess.run(
            [str(binary), "--model", str(model), "--lang", "en", "--quant", "q8",
             "--threads", str(threads), "--condition",
             "duration_delta=" + env.get("MYTHVEIL_PHONON_DURATION_DELTA", "0.2"),
             str(sentence), "-o", str(output)],
            text=True, capture_output=True, timeout=timeout, check=False, env=env
        )
    if result.returncode != 0 or not output.is_file() or output.stat().st_size < 4096:
        detail = (result.stderr or result.stdout or "").strip()[-900:]
        raise RuntimeError("Phonon sentence synthesis failed, exit="
                           + str(result.returncode) + ": " + detail)
    import wave
    try:
        with wave.open(str(output), "rb") as wav:
            if wav.getnchannels() != 1 or wav.getframerate() != 24000 or wav.getnframes() < 1:
                raise RuntimeError("Phonon WAV has unexpected channel/rate/frame metadata.")
    except (wave.Error, OSError) as exc:
        raise RuntimeError("Phonon did not produce a valid 24 kHz mono WAV.") from exc
    return output


def synthesize_narration_with_timeline(text, voice, output, timeline_path,
                                       queue_timeout=900, timeout=1200):
    """Create English-only sentence-timed narration with Phonon."""
    import struct
    import tempfile

    output = Path(output)
    timeline_path = Path(timeline_path)
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists() or output.is_symlink() or timeline_path.exists() or timeline_path.is_symlink():
        raise FileExistsError("Narration or timeline already exists; no overwrite.")
    source = re.sub(r"[ \t]+", " ", str(text or "")).strip()
    sentences = [x.strip() for x in re.split(r"(?<=[.!?])\s+", source) if _has_spoken_content(x)]
    if not sentences:
        raise ValueError("Narration contains no speakable sentences.")

    phonon = _phonon_runtime()
    if not phonon:
        raise RuntimeError("Phonon is required for English narration.")
    ffmpeg = os.environ.get("MYTHVEIL_FFMPEG", "ffmpeg")
    cursor = 0.0
    segments = []
    with tempfile.TemporaryDirectory(dir=str(output.parent)) as temp_dir:
        merged = Path(temp_dir) / "narration.f32"
        with merged.open("wb") as combined:
            for index, sentence in enumerate(sentences):
                raw = Path(temp_dir) / ("sentence_" + str(index).zfill(4) + ".f32")
                wav = Path(temp_dir) / ("sentence_" + str(index).zfill(4) + ".wav")
                _phonon_sentence_to_wav(sentence, wav, queue_timeout=queue_timeout, timeout=timeout)
                normalize = [ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
                             "-i", str(wav), "-ac", "1", "-ar", "22050",
                             "-af", f"atempo={NARRATION_SPEED_FACTOR:.2f}", "-f", "f32le", str(raw)]
                _run_audio_ffmpeg(normalize, "Phonon normalization", timeout=180,
                                  segment_index=index)

                size = raw.stat().st_size if raw.is_file() else 0
                if size < 48 or size % 4:
                    raise RuntimeError("Normalized narration PCM is invalid.")
                spoken_duration = size / (4.0 * 22050.0)
                pause = 0.0
                if index < len(sentences) - 1:
                    ending = sentence.rstrip()[-1:]
                    pause = 0.78 if ending in "?!" else (
                        0.58 if ending == "." else (
                            0.44 if ending in ";:" else (0.32 if ending == "," else 0.38)
                        )
                    )
                combined.write(raw.read_bytes())
                if pause:
                    combined.write(struct.pack("<f", 0.0) * int(22050 * pause))
                segments.append({
                    "scene_index": None, "speaker_id": None, "role": "narrator",
                    "text": sentence, "start_seconds": round(cursor, 6),
                    "end_seconds": round(cursor + spoken_duration, 6),
                    "pause_after_seconds": round(pause, 6),
                    "provider": "phonon",
                })
                cursor += spoken_duration + pause

        if merged.stat().st_size < 4096:
            raise RuntimeError("Combined narration is unexpectedly small.")
        _run_audio_ffmpeg([
            ffmpeg, "-y", "-hide_banner", "-loglevel", "error",
            "-f", "f32le", "-ar", "22050", "-ac", "1", "-i", str(merged),
            "-af", "loudnorm=I=-17:TP=-2:LRA=7", "-c:a", "pcm_s16le", str(output)
        ], "final narration WAV encoding", timeout=300)

    if not output.is_file() or output.stat().st_size < 4096:
        raise RuntimeError("Narration engine did not produce a valid narration WAV.")
    timeline_path.write_text(json.dumps({
        "schema_version": AUDIO_TIMELINE_SCHEMA_VERSION,
        "speed_factor": NARRATION_SPEED_FACTOR, "sample_rate": 22050,
        "provider": "phonon",
        "duration_seconds": round(cursor, 6), "segments": segments
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return output



# Subtitle rendering lives exclusively in pipeline.subtitle_engine.

def make_audio(job_id):
    import struct
    import tempfile
    script = read_script(job_id)
    narrator = {"id": "phonon-31m-en", "role": "narrator", "model": None}
    output = job_dir(job_id) / "audio" / "narration.wav"
    raw_output = output.with_suffix(".raw")
    audio_dir = output.parent
    timeline_path = audio_dir / "audio_timeline.json"

    # A previous attempt may have finished writing audio before failing while
    # recording the stage. Reuse it only when both WAV and timeline validate.
    reusable_audio = False
    if output.exists() and timeline_path.exists():
        try:
            import wave
            if output.is_symlink() or timeline_path.is_symlink():
                raise PermissionError("Audio recovery artifacts cannot be symbolic links.")
            timeline_data = json.loads(timeline_path.read_text(encoding="utf-8"))
            with wave.open(str(output), "rb") as wav:
                wav_duration = wav.getnframes() / float(wav.getframerate())
                wav_valid = (
                    wav.getnframes() > 0 and wav.getframerate() == 22050
                    and wav.getnchannels() == 1 and wav_duration > 0
                )
            reusable_audio = (
                wav_valid and output.stat().st_size >= 4096
                and isinstance(timeline_data, dict)
                and timeline_data.get("schema_version") == AUDIO_TIMELINE_SCHEMA_VERSION
                and float(timeline_data.get("speed_factor", 0)) == NARRATION_SPEED_FACTOR
                and isinstance(timeline_data.get("segments"), list)
                and bool(timeline_data.get("segments"))
                and float(timeline_data.get("duration_seconds", 0)) > 0
                and all(
                    isinstance(item, dict)
                    and isinstance(item.get("scene_index"), int)
                    and 0 <= item["scene_index"] < len(script.get("scenes", []))
                    and float(item.get("start_seconds", -1)) >= 0
                    and float(item.get("end_seconds", 0)) > float(item.get("start_seconds", -1))
                    for item in timeline_data["segments"]
                )
                and {int(item["scene_index"]) for item in timeline_data["segments"]}
                    >= {index for index, scene in enumerate(script.get("scenes", []))
                        if str(scene.get("narration_segment", "")).strip()}
            )
        except Exception:
            reusable_audio = False
    if reusable_audio:
        job = load_job(job_id)
        job.setdefault("outputs", {})["audio"] = str(output)
        job["outputs"]["audio_timeline"] = str(timeline_path)
        job["outputs"]["audio_duration_seconds"] = float(timeline_data["duration_seconds"])
        job["outputs"].setdefault("voice_id", narrator["id"])
        save_job(job)
        set_stage(job_id, "audio_captions", "complete",
                  "Guardian reused independently validated narration WAV and audio timeline.")
        return output

    for partial in (output, raw_output, timeline_path):
        if partial.exists() or partial.is_symlink():
            _quarantine_partial_artifact(partial)

    # Render each scene's spoken lines in order. Ryan remains the narrator;
    # dialogue is assigned to the dedicated female/male character voice.
    spoken_segments = []
    dialogue_voice_ids = {}
    for scene_index, scene in enumerate(script["scenes"]):
        segment_text = str(scene.get("narration_segment", "")).strip()
        if not segment_text:
            continue
        dialogue = scene.get("dialogue", [])
        characters = scene.get("visual", {}).get("characters", [])
        # Ignore optional visual character records without a usable ID.
        # read_script has already rejected any dialogue that references one.
        char_map = {
            str(item.get("character_id", "")).strip(): item
            for item in characters
            if isinstance(item, dict) and str(item.get("character_id", "")).strip()
        }
        dialogue_spans, scene_voice_ids = _ordered_dialogue_spans(
            segment_text, dialogue, char_map,
            voice_selector=lambda speaker_id, profile: {
                "id": "phonon-31m-en", "role": "character", "model": None
            }
        )
        dialogue_voice_ids.update(scene_voice_ids)
        cursor = 0
        for span_start, span_end, dialogue_voice, speaker_id in dialogue_spans:
            if span_start < cursor:
                raise ValueError("Dialogue lines overlap in the scene transcript.")
            narrator_text = segment_text[cursor:span_start]
            for sentence in re.split(r"(?<=[.!?])\s+", narrator_text):
                if _has_spoken_content(sentence):
                    spoken_segments.append(_narrator_segment(sentence, narrator, scene_index))
            spoken_text = segment_text[span_start:span_end].strip()
            spoken_segments.append((spoken_text, dialogue_voice, None, speaker_id, scene_index))
            cursor = span_end
        narrator_text = segment_text[cursor:]
        for sentence in re.split(r"(?<=[.!?])\s+", narrator_text):
            if _has_spoken_content(sentence):
                spoken_segments.append(_narrator_segment(sentence, narrator, scene_index))

    if not spoken_segments:
        raise ValueError("No spoken scene segments were available.")

    phonon_runtime = _phonon_runtime()
    if not phonon_runtime:
        raise RuntimeError("Phonon is required for all English speech.")
    use_phonon_narrator = True
    provider_name = "phonon"
    set_stage(job_id, "audio_captions", "running",
              "Phonon English narration and character speech started.")

    try:
        audio_timeline = []
        timeline_cursor = 0.0
        with tempfile.TemporaryDirectory(dir=str(audio_dir)) as temp_dir:
            merged = Path(temp_dir) / "narration.raw"
            with merged.open("wb") as combined:
                for index, (sentence, voice, model, speaker_id, scene_index) in enumerate(spoken_segments):
                    raw_segment = Path(temp_dir) / f"spoken_{index:04d}.f32"
                    phonon_wav = Path(temp_dir) / f"spoken_{index:04d}.wav"
                    try:
                        _phonon_sentence_to_wav(sentence, phonon_wav, queue_timeout=900, timeout=1200)
                    except Exception as exc:
                        raise RuntimeError(
                            "Phonon speech output diagnostic: segment=" + str(index)
                            + ", speaker=" + str(speaker_id or "narrator")
                            + ", voice=phonon-31m-en: " + type(exc).__name__ + ": " + str(exc)[:500]
                        ) from exc
                    speech_filter, voice_effects = _speech_filter_chain(speaker_id)
                    normalize_cmd = [
                        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                        "-i", str(phonon_wav), "-ac", "1", "-ar", "22050",
                        "-af", speech_filter, "-f", "f32le", str(raw_segment)
                    ]
                    _run_audio_ffmpeg(normalize_cmd, "Phonon segment normalization",
                                      timeout=180, segment_index=index)

                    if (not raw_segment.is_file() or raw_segment.stat().st_size < 48
                            or raw_segment.stat().st_size % 4):
                        raise RuntimeError(
                            "Speech normalization produced invalid float32 PCM "
                            f"(bytes={raw_segment.stat().st_size if raw_segment.exists() else 0})."
                        )
                    combined.write(raw_segment.read_bytes())
                    segment_duration = raw_segment.stat().st_size / (4 * 22050)
                    pause_seconds = 0.0
                    if index < len(spoken_segments) - 1:
                        next_role = spoken_segments[index + 1][1]["role"]
                        pause_seconds = _spoken_pause_seconds(sentence, voice["role"], next_role)
                        combined.write(struct.pack("<f", 0.0) * int(22050 * pause_seconds))
                    audio_timeline.append({
                        "scene_index": scene_index,
                        "speaker_id": speaker_id,
                        "role": voice["role"],
                        "text": sentence,
                        "provider": "phonon",
                        "voice_effects": voice_effects,
                        "start_seconds": round(timeline_cursor, 6),
                        "end_seconds": round(timeline_cursor + segment_duration, 6),
                        "pause_after_seconds": round(pause_seconds, 6),
                    })
                    timeline_cursor += segment_duration + pause_seconds

            if merged.stat().st_size < 4096:
                raise RuntimeError("Combined speech audio is invalid.")
            _run_audio_ffmpeg([
                "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
                "-f", "f32le", "-ar", "22050", "-ac", "1", "-i", str(merged),
                "-c:a", "pcm_s16le", str(output)
            ], "final narration WAV encoding", timeout=300)

        if not output.is_file() or output.stat().st_size < 4096:
            raise RuntimeError("FFmpeg did not produce a valid speech WAV.")
        timeline_path = audio_dir / "audio_timeline.json"
        timeline_path.write_text(
            json.dumps({"schema_version": AUDIO_TIMELINE_SCHEMA_VERSION,
        "speed_factor": NARRATION_SPEED_FACTOR, "sample_rate": 22050,
                        "segments": audio_timeline,
                        "duration_seconds": round(timeline_cursor, 6)},
                       ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8"
        )
        job = load_job(job_id)
        job["outputs"]["audio"] = str(output)
        job["outputs"]["audio_timeline"] = str(timeline_path)
        job["outputs"]["audio_duration_seconds"] = round(timeline_cursor, 6)
        job["outputs"]["voice_id"] = "phonon-31m-en"
        # Preserve the historical string-valued voice-ID contract for existing
        # consumers; publish DSP settings separately as additive metadata.
        job["outputs"]["dialogue_voice_ids"] = {
            speaker_id: "phonon-31m-en" for speaker_id in dialogue_voice_ids
        }
        job["outputs"]["dialogue_voice_effects"] = {
            speaker_id: _character_voice_effects(speaker_id)
            for speaker_id in dialogue_voice_ids
        }
        job["outputs"]["narration_provider"] = provider_name
        save_job(job)
        set_stage(job_id, "audio_captions", "complete",
                  "Phonon narration with stable per-character pitch/speed effects; sentence timing measured from processed audio.")
        return output
    except Exception as exc:
        fail_job(job_id, "audio_captions", f"{type(exc).__name__}: {exc}")
        raise


def _build_cinematic_audio_mix(job_id, script, narration, duration, durations, temp, ffmpeg):
    """Build a narration-led mix using the saved niche's expandable audio profile."""
    from pipeline.audio_library import get_audio_profile

    job = load_job(job_id)
    profile = get_audio_profile(job)
    music_file = profile["music"]
    ambient_files = [p for p in profile["ambience"] if p.is_file()]
    effect_files = [p for p in profile["effects"] if p.is_file()]
    if not music_file.is_file():
        raise FileNotFoundError("Original cinematic music bed could not be created.")

    command = [ffmpeg, "-y", "-i", str(narration)]
    filters = ["[0:a]volume=1.0,asplit=2[narration][narration_sidechain]"]
    mix_labels = ["[narration]"]
    input_index = 1

    if music_file:
        command += ["-stream_loop", "-1", "-i", str(music_file)]
        filters.append(
            f"[{input_index}:a]atrim=duration={duration:.3f},"
            f"volume={float(profile.get('music_level', 0.032)):.3f}[music_source]"
        )
        filters.append(
            "[music_source][narration_sidechain]sidechaincompress="
            "threshold=0.04:ratio=8:attack=25:release=500[music]"
        )
        mix_labels.append("[music]")
        input_index += 1

    for index, ambient in enumerate(ambient_files[:2]):
        command += ["-stream_loop", "-1", "-i", str(ambient)]
        level = 0.035 if index == 0 else 0.015
        label = f"ambient{index}"
        filters.append(
            f"[{input_index}:a]atrim=duration={duration:.3f},"
            f"volume={level:.3f}[{label}]"
        )
        mix_labels.append(f"[{label}]")
        input_index += 1

    from pipeline.audio_library import ASSETS, ROOT

    available = {
        key: ROOT / relative
        for key, relative in ASSETS.items()
        if (ROOT / relative).is_file()
    }

    def pick(*names):
        for name in names:
            if name in available:
                return available[name]
        return None

    events = []
    scene_start = 0.0

    for index, scene in enumerate(script["scenes"]):
        visual = scene.get("visual") if isinstance(scene.get("visual"), dict) else {}
        character_details = " ".join(
            str(item.get("name", "")) + " " + str(item.get("design", "")) + " "
            + str(item.get("action", ""))
            for item in visual.get("characters", []) if isinstance(item, dict)
        )
        visual_context = " ".join(
            [str(visual.get("setting", "")), str(visual.get("mood", "")),
             str(visual.get("action", "")), " ".join(map(str, visual.get("props", []))),
             character_details]
        )
        description = (
            str(scene.get("beat", "")) + " "
            + str(scene.get("narration_segment", "")) + " "
            + visual_context
        ).casefold()

        cues = []
        # Prioritize story action and twists before recurring character species.
        if any(x in description for x in ("betray", "double-cross", "secret identity", "false memory", "trap was")):
            cues = [pick("heartbeat", "pulse"), pick("reverse_swell", "reveal"), pick("low_boom", "deep_hit")]
        elif any(x in description for x in ("reveal", "revealed", "discovery", "shocking", "revelation", "unmasked")):
            cues = [pick("reverse_swell", "rising_sweep"), pick("deep_hit", "low_boom"), pick("eerie_drone", "pulse")]
        elif any(x in description for x in ("chase", "running", "sprinting", "flee", "escaping", "attack", "falls", "crashes", "slams")):
            cues = [pick("impact", "deep_hit"), pick("airy_whoosh", "whoosh"), pick("heartbeat", "pulse")]
        elif any(x in description for x in ("walk", "walking", "approach", "approaching", "footstep", "hoofstep", "steps toward")):
            cues = [pick("impact", "deep_hit"), pick("airy_whoosh", "whoosh"), pick("tension_drone", "pulse")]
        elif any(x in description for x in ("opens", "opening", "unlocks", "turns the key", "metal door", "chain", "lock", "gate")):
            cues = [pick("metal_hit", "impact"), pick("low_boom", "rumble"), pick("reverse_swell", "reveal")]
        elif any(x in description for x in ("waterfall", "river", "stream", "rain", "storm", "thunder", "waves", "underwater")):
            cues = [pick("water", "rain", "nature"), pick("thunder", "rumble"), pick("airy_whoosh", "whoosh")]
        elif any(x in description for x in ("threat", "danger", "fear", "dread", "silhouettes", "flashlights")):
            cues = [pick("tension_drone", "eerie_drone"), pick("heartbeat", "pulse"), pick("low_boom", "deep_hit")]
        elif any(x in description for x in ("humming", "resonance", "glowing", "energy", "signal", "screen", "digital")):
            cues = [pick("futuristic_drone", "eerie_drone"), pick("digital", "glitch"), pick("pulse", "rumble")]
        elif any(x in description for x in ("forest", "jungle", "vines", "canopy", "wind", "mountain")):
            cues = [pick("forest_wind", "wind", "nature"), pick("airy_whoosh", "whoosh"), pick("eerie_drone", "wonder_drone")]
        elif any(x in description for x in ("mirror", "bronze", "metal", "artifact", "carved", "mural")):
            cues = [pick("metal_hit", "impact"), pick("eerie_drone", "pulse"), pick("reverse_swell", "reveal")]
        elif any(x in description for x in ("mystery", "secret", "unknown", "clue", "shadow", "ancient")):
            cues = [pick("tension_drone", "eerie_drone"), pick("clock", "pulse"), pick("reverse_swell", "reveal")]
        scene_duration = durations[index]
        positions = (0.18, 0.52, 0.84)
        if any(x in description for x in ("betray", "threat", "attack", "danger", "chase", "shocking", "revealed")):
            intensity = (0.17, 0.14, 0.11)
        elif any(x in description for x in ("mystery", "secret", "clue", "unknown")):
            intensity = (0.12, 0.10, 0.09)
        else:
            intensity = (0.13, 0.10, 0.08)
        for cue_index, sound in enumerate(cues[:3]):
            if sound and sound.is_file():
                event_time = scene_start + scene_duration * positions[cue_index]
                if event_time < duration:
                    events.append((sound, event_time, intensity[cue_index]))
        scene_start += scene_duration

    for sound, _, _ in events:
        command += ["-i", str(sound)]

    for index, (sound, event_time, level) in enumerate(events):
        delay = round(event_time * 1000)
        label = f"sfx{index}"
        filters.append(
            f"[{input_index}:a]atrim=duration=4,"
            f"volume={level:.3f},"
            "afade=t=in:st=0:d=0.08,"
            "afade=t=out:st=3.2:d=0.8,"
            f"adelay={delay}|{delay}[{label}]"
        )
        mix_labels.append(f"[{label}]")
        input_index += 1

    filters.append(
        "".join(mix_labels)
        + f"amix=inputs={len(mix_labels)}:duration=first:"
          "dropout_transition=0:normalize=0,"
          "alimiter=limit=0.95[mixed]"
    )

    mixed_audio = temp / "cinematic_audio_mix.wav"
    command += [
        "-filter_complex", ";".join(filters),
        "-map", "[mixed]",
        "-t", f"{duration:.3f}",
        "-c:a", "pcm_s16le",
        str(mixed_audio)
    ]

    _run_audio_ffmpeg(
        command, "cinematic audio mix", timeout=600
    )

    if not mixed_audio.is_file() or mixed_audio.stat().st_size < 10000:
        raise RuntimeError("Cinematic audio mix failed validation.")

    return mixed_audio, {
        "library_version": profile["library_version"],
        "niche": profile["niche"],
        "profile_group": profile["group"],
        "music": str(music_file) if music_file else None,
        "ambience": [str(p) for p in ambient_files[:2]],
        "scene_effect_count": len(events),
        "sfx_design": "visual-context-aware up-to-three-cue design",
        "music_style": profile.get("music_style", "original_non_devotional_cinematic_suspense"),
        "music_level": profile.get("music_level", 0.032),
        "music_ducking": "sidechain-compressed under narration",
    }



