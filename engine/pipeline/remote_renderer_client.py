"""Low-resource compatibility client for the private-first hosted Mythveil queue.

The device only writes the private job request and waits for the scheduled public runner.
Rendering and verification run on GitHub-hosted workers; the full master stays private.
"""
from __future__ import annotations
import base64, hashlib, json, os, re, stat, time, tempfile, zipfile, urllib.error, urllib.parse, urllib.request
from pathlib import Path

PUBLIC_REPO = "satishsapkota111-stack/Mythveil-Pub"
PRIVATE_REPO = "satishsapkota111-stack/Mythveil"
WORKFLOW = "mythveil-render.yml"
SOURCE_REF = "bridge-prep"
ALLOWED_SOURCE_REFS = frozenset({"bridge-prep"})

class RemoteRenderError(RuntimeError): pass

def _github_token():
    """Read a token from the Creator environment or the protected Termux token file."""
    for name in ("MYTHVEIL_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN"):
        value = os.environ.get(name, "").strip()
        if value:
            return value
    path = Path.home() / ".config" / "mythveil" / "github-token"
    try:
        if path.is_symlink() or not path.is_file():
            return None
        info = path.stat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077 or info.st_size > 8192):
            raise RemoteRenderError("Termux GitHub token file is not a private, owner-only regular file.")
        value = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RemoteRenderError("Unable to read the protected Termux GitHub token file.") from exc
    return value or None

def _request(url, token, method="GET", data=None, accept="application/vnd.github+json"):
    headers={"Accept":accept,"Authorization":"Bearer "+token,"X-GitHub-Api-Version":"2022-11-28","User-Agent":"Mythveil-Termux-Agent"}
    if data is not None: headers["Content-Type"]="application/json"
    req=urllib.request.Request(url,data=data,headers=headers,method=method)
    try:
        with urllib.request.urlopen(req,timeout=45) as response: return response.read()
    except urllib.error.HTTPError as exc:
        detail=exc.read(1500).decode("utf-8","replace")
        raise RemoteRenderError(f"GitHub API {exc.code}: {detail}") from exc

def _store_private_asset(job_id: str, key: str, source: str | Path, token: str) -> dict:
    """Upload one private media asset to the private render queue and return its digest."""
    if not re.fullmatch(r"[a-z0-9_-]{1,32}", str(key)):
        raise RemoteRenderError("Invalid private render asset key.")
    path = Path(source)
    if path.is_symlink() or not path.is_file():
        raise RemoteRenderError("Private render asset is missing or unsafe: " + str(path))
    raw = path.read_bytes()
    if not raw or len(raw) > 50_000_000:
        raise RemoteRenderError("Private render asset is empty or exceeds the 50 MB limit.")
    digest = hashlib.sha256(raw).hexdigest()
    suffix = path.suffix.lower()
    if suffix not in {".wav", ".json", ".ass", ".zip"}:
        raise RemoteRenderError("Unsupported private render asset type: " + suffix)
    relative = f"render-queue/assets/{job_id}/{key}{suffix}"
    url = f"https://api.github.com/repos/{PRIVATE_REPO}/contents/{relative}"
    existing_sha = None
    try:
        existing = json.loads(_request(url + "?ref=render-queue", token))
        existing_sha = existing.get("sha")
        existing_raw = base64.b64decode(existing.get("content", ""))
        if existing_raw == raw:
            return {"path": relative, "sha256": digest, "bytes": len(raw)}
    except RemoteRenderError as exc:
        if "API 404" not in str(exc):
            raise
    body = {"message": "Store private Mythveil render asset " + job_id + "/" + key,
            "content": base64.b64encode(raw).decode("ascii"), "branch": "render-queue"}
    if existing_sha:
        body["sha"] = existing_sha
    _request(url, token, "PUT", json.dumps(body).encode())
    return {"path": relative, "sha256": digest, "bytes": len(raw)}


def _store_private_native_project(job_id: str, source: str | Path, token: str) -> dict:
    """Package one authored native B10 project and upload it only to the private queue."""
    root = Path(source)
    if root.is_symlink() or not root.is_dir():
        raise RemoteRenderError("Native B10 project must be a real private directory.")
    manifest = root / "manifest.json"
    scene = root / "scene.py"
    if manifest.is_symlink() or scene.is_symlink() or not manifest.is_file() or not scene.is_file():
        raise RemoteRenderError("Native B10 project must contain manifest.json and scene.py.")
    with tempfile.TemporaryDirectory(prefix="mythveil-b10-") as temporary:
        archive = Path(temporary) / "native_project.zip"
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
            for item in sorted(root.rglob("*")):
                if item.is_symlink():
                    raise RemoteRenderError("Native B10 project cannot contain symlinks.")
                if item.is_file():
                    relative = item.relative_to(root)
                    if relative.is_absolute() or ".." in relative.parts:
                        raise RemoteRenderError("Native B10 project contains an unsafe path.")
                    bundle.write(item, relative.as_posix())
        if archive.stat().st_size > 50_000_000:
            raise RemoteRenderError("Native B10 project archive exceeds the 50 MB private upload limit.")
        return _store_private_asset(job_id, "native_project", archive, token)


def _resolve_source_commit(source_ref: str, token: str) -> str:
    ref = str(source_ref or "").strip()
    if (ref not in ALLOWED_SOURCE_REFS):
        raise RemoteRenderError("Renderer source ref is not in the production allowlist; refusing checkout.")
    url = f"https://api.github.com/repos/{PRIVATE_REPO}/commits/{urllib.parse.quote(ref, safe='/')}"
    try:
        result = json.loads(_request(url, token))
    except (ValueError, TypeError) as exc:
        raise RemoteRenderError("Unable to resolve renderer source ref to a private commit.") from exc
    commit = str(result.get("sha") or "").lower()
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise RemoteRenderError("GitHub did not return a valid immutable renderer commit SHA.")
    return commit


def _store_private_request(job_id: str, engine: str, script: dict, token: str,
                           source_commit: str, source_branch: str,
                           assets: dict | None = None,
                           native_project_path: str | Path | None = None) -> None:
    """Commit a small request and its media references to the private render queue."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{3,64}", str(job_id)):
        raise RemoteRenderError("Invalid Mythveil job ID.")
    if not isinstance(script, dict):
        raise RemoteRenderError("Render request payload must be a JSON object.")
    source_commit = str(source_commit or "").lower()
    if source_branch not in ALLOWED_SOURCE_REFS:
        raise RemoteRenderError("Render request source branch is not in the production allowlist.")
    if not re.fullmatch(r"[0-9a-f]{40}", source_commit):
        raise RemoteRenderError("Render requests require an immutable 40-character source commit SHA.")
    asset_refs = {}
    for key, source in (assets or {}).items():
        asset_refs[key] = _store_private_asset(job_id, key, source, token)
    path = f"render-queue/requests/{job_id}.json"
    url = f"https://api.github.com/repos/{PRIVATE_REPO}/contents/{path}"
    field = "plan" if engine == "director" else "script"
    payload = {"job_id": job_id, "engine": engine, field: script,
               "queue": {"schema_version": 1, "status": "ready",
                         "source_ref": source_commit, "source_commit": source_commit,
                         "source_branch": source_branch}}
    if native_project_path is not None:
        if engine != "director":
            raise RemoteRenderError("Native B10 projects are supported only by the Director lane.")
        native_ref = _store_private_native_project(job_id, native_project_path, token)
        asset_refs["native_project"] = native_ref
        payload["native_project_asset"] = native_ref
    if asset_refs:
        payload["assets"] = asset_refs
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(raw) > 2_000_000:
        raise RemoteRenderError("Render request is too large; send media assets as private references only.")
    encoded = base64.b64encode(raw).decode("ascii")
    try:
        existing = json.loads(_request(url + "?ref=render-queue", token))
        existing_raw = base64.b64decode(existing.get("content", ""))
        if json.loads(existing_raw) != payload:
            raise RemoteRenderError("A different private render request already exists for this job ID.")
        return
    except RemoteRenderError as exc:
        if "API 404" not in str(exc):
            raise
    body = {"message": "Queue private Mythveil render " + job_id,
            "content": encoded, "branch": "render-queue"}
    _request(url, token, "PUT", json.dumps(body).encode())


def dispatch_and_download(job_id: str, engine: str, script: dict, output_dir: str | Path,
                          source_ref: str = SOURCE_REF, timeout_seconds: int = 3600,
                          status_callback=None, assets: dict | None = None,
                          native_project_path: str | Path | None = None) -> dict:
    token=_github_token()
    if not token: raise RemoteRenderError("Set MYTHVEIL_GITHUB_TOKEN in the Termux agent environment; no local render fallback is permitted.")
    if engine not in {"stickstage", "director"}: raise RemoteRenderError("Unsupported hosted renderer lane.")
    source_commit = _resolve_source_commit(source_ref, token)
    _store_private_request(job_id,engine,script,token,source_commit=source_commit,
                           source_branch=source_ref,assets=assets,
                           native_project_path=native_project_path)
    # The public runner polls the private queue on a schedule. Do not dispatch Actions
    # from Termux: this keeps production scheduling and rendering off the phone.
    tag="mythveil-render-"+job_id
    release_url=f"https://api.github.com/repos/{PRIVATE_REPO}/releases/tags/{urllib.parse.quote(tag)}"
    deadline=time.monotonic()+timeout_seconds
    release=None
    required=(job_id+"_telegram.mp4","private-receipt.json","render-report.json")
    while time.monotonic()<deadline:
        try:
            candidate=json.loads(_request(release_url,token))
            candidate_assets={item["name"]:item for item in candidate.get("assets",[])}
            if all(name in candidate_assets for name in required):
                release=candidate
                break
            if status_callback: status_callback("returning",None,candidate.get("html_url"))
        except RemoteRenderError as exc:
            if "API 404" not in str(exc):
                raise
            if status_callback: status_callback("queued",None,None)
        time.sleep(30)
    if release is None:
        raise RemoteRenderError("Hosted production has not returned a complete private release before the timeout; inspect the private queue and public runner.")
    assets={item["name"]:item for item in release.get("assets",[])}
    dest=Path(output_dir);dest.mkdir(parents=True,exist_ok=True)
    downloaded={}
    for name in required:
        asset=assets[name]
        raw=_request(asset["url"],token,accept="application/octet-stream")
        path=dest/name;path.write_bytes(raw);downloaded[name]=path
    receipt=json.loads(downloaded["private-receipt.json"].read_text(encoding="utf-8"))
    telegram_digest=hashlib.sha256(downloaded[job_id+"_telegram.mp4"].read_bytes()).hexdigest()
    if (receipt.get("status")!="private_receipt_verified" or receipt.get("telegram_sha256")!=telegram_digest
            or not receipt.get("output_sha256") or receipt.get("source_commit")!=source_commit):
        raise RemoteRenderError("Downloaded Telegram MP4 does not match the private SHA-256 receipt.")
    # Keep the large master in the private release; Termux downloads only the
    # review-ready rendition and can retrieve the master later when necessary.
    return {"video":str(downloaded[job_id+"_telegram.mp4"]),"telegram_video":str(downloaded[job_id+"_telegram.mp4"]),"report":str(downloaded["render-report.json"]),"receipt":receipt,"workflow_run":release.get("html_url"),"sha256":receipt["output_sha256"],"telegram_sha256":telegram_digest}


def download_private_master(job_id: str, release_tag: str, output_path: str | Path) -> str:
    """Fetch the full-quality master only when a later approved upload needs it."""
    token=_github_token()
    if not token: raise RemoteRenderError("Set MYTHVEIL_GITHUB_TOKEN before retrieving the private master.")
    release=json.loads(_request(f"https://api.github.com/repos/{PRIVATE_REPO}/releases/tags/{urllib.parse.quote(release_tag)}",token))
    assets={item["name"]:item for item in release.get("assets",[])}
    for name in (job_id+".mp4","private-receipt.json"):
        if name not in assets: raise RemoteRenderError("Private master release is missing "+name)
    receipt=json.loads(_request(assets["private-receipt.json"]["url"],token,accept="application/octet-stream"))
    destination=Path(output_path)
    destination.parent.mkdir(parents=True,exist_ok=True)
    if destination.is_file():
        existing=hashlib.sha256(destination.read_bytes()).hexdigest()
        if existing==receipt.get("output_sha256"): return str(destination)
        raise RemoteRenderError("Existing local master does not match the private receipt; refusing overwrite.")
    raw=_request(assets[job_id+".mp4"]["url"],token,accept="application/octet-stream")
    digest=hashlib.sha256(raw).hexdigest()
    if receipt.get("status")!="private_receipt_verified" or receipt.get("output_sha256")!=digest:
        raise RemoteRenderError("Downloaded full-quality master does not match the private SHA-256 receipt.")
    temporary=destination.with_suffix(destination.suffix+".part")
    temporary.write_bytes(raw)
    if hashlib.sha256(temporary.read_bytes()).hexdigest()!=receipt.get("output_sha256"):
        temporary.unlink(missing_ok=True)
        raise RemoteRenderError("Temporary private master failed checksum verification.")
    os.replace(temporary,destination)
    return str(destination)
