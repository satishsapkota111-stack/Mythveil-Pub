from __future__ import annotations

import os
import shutil
import signal
import socket
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


def configure_runtime_environment() -> str | None:
    prefix = Path(os.environ.get("PREFIX") or "/data/data/com.termux/files/usr")
    os.environ.setdefault("PREFIX", str(prefix))
    bin_dir = str(prefix / "bin")
    path_parts = os.environ.get("PATH", "").split(os.pathsep)
    if bin_dir not in path_parts:
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")
    candidates = (
        prefix / "var" / "run" / "mythveil-agent-ssh-agent.socket",
        prefix / "var" / "run" / "ssh-agent.socket",
    )
    ssh_add = shutil.which("ssh-add")
    def has_loaded_identity(candidate: Path) -> bool:
        if not ssh_add:
            return False
        probe_env = os.environ.copy()
        probe_env["SSH_AUTH_SOCK"] = str(candidate)
        probe_env["MYTHVEIL_SSH_AUTH_SOCK"] = str(candidate)
        try:
            probe = subprocess.run(
                [ssh_add, "-l"], env=probe_env, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, timeout=4, check=False,
            )
            return probe.returncode == 0
        except (OSError, subprocess.TimeoutExpired):
            return False
    existing = [candidate for candidate in candidates if candidate.exists()]
    selected = next((candidate for candidate in existing if has_loaded_identity(candidate)), None)
    identity_loaded = selected is not None
    if selected is None and existing:
        selected = existing[0]
    if selected is not None:
        os.environ["MYTHVEIL_SSH_AUTH_SOCK"] = str(selected)
        os.environ["SSH_AUTH_SOCK"] = str(selected)
    # Mythveil now routes directly through its cloud provider adapters.
    os.environ["MYTHVEIL_OMNIROUTE_ENABLED"] = "0"
    os.environ["MYTHVEIL_HEADROOM_ENABLED"] = "0"
    print(
        "JARVIS_RUNTIME_ENV "
        + "ssh_agent_socket=" + (str(selected) if selected else "unavailable")
        + " identity_loaded=" + str(identity_loaded).lower()
        + " omniroute=disabled headroom=disabled",
        flush=True,
    )
    return str(selected) if selected else None


def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.4):
            return True
    except OSError:
        return False


def _listener_pids(port: int) -> set[int]:
    inodes: set[str] = set()
    port_hex = format(port, "04X")
    for table in (Path("/proc/net/tcp"), Path("/proc/net/tcp6")):
        try:
            rows = table.read_text(encoding="ascii", errors="ignore").splitlines()[1:]
        except OSError:
            continue
        for row in rows:
            fields = row.split()
            if len(fields) > 9 and fields[3] == "0A" and fields[1].rsplit(":", 1)[-1].upper() == port_hex:
                inodes.add(fields[9])
    pids: set[int] = set()
    if not inodes:
        return pids
    try:
        proc_entries = [entry for entry in Path("/proc").iterdir() if entry.name.isdigit()]
    except OSError:
        return pids
    for entry in proc_entries:
        try:
            for fd in (entry / "fd").iterdir():
                target = os.readlink(fd)
                if target.startswith("socket:[") and target[8:-1] in inodes:
                    pids.add(int(entry.name))
                    break
        except (OSError, PermissionError):
            continue
    return pids


def _read_process_cmdline(proc_entry: Path) -> list[str]:
    """Read /proc cmdline as argv entries using its actual NUL-byte separators."""
    try:
        raw = (proc_entry / "cmdline").read_bytes()
    except (OSError, PermissionError):
        return []
    return [part.decode("utf-8", "replace") for part in raw.split(bytes([0])) if part]


def _matching_provider_processes(process_marker: str) -> dict[int, str]:
    """Return exact retired-provider processes; fail closed if current-user argv is unreadable."""
    marker = str(process_marker).casefold()
    matches: dict[int, str] = {}
    entries = [entry for entry in Path("/proc").iterdir() if entry.name.isdigit()]
    current_uid = os.getuid()
    for entry in entries:
        try:
            if entry.stat().st_uid != current_uid:
                continue
            raw = (entry / "cmdline").read_bytes()
        except ProcessLookupError:
            continue
        except OSError as exc:
            raise OSError(
                "Cannot verify current-user process identity for PID " + entry.name
            ) from exc
        argv = [
            item.decode("utf-8", "replace")
            for item in raw.split(bytes([0])) if item
        ]
        lowered = " ".join(argv).casefold()
        if marker == "omniroute":
            identity_matches = (
                "omniroute" in lowered
                and (" serve " in (" " + lowered + " ")
                     or "/integrations/omniroute/" in lowered)
            )
        elif marker == "headroom":
            identity_matches = (
                "headroom" in lowered
                and (" proxy " in (" " + lowered + " ")
                     or "/integrations/headroom/" in lowered)
            )
        else:
            identity_matches = False
        if identity_matches:
            matches[int(entry.name)] = " ".join(argv)[:240]
    return matches


def _matching_provider_listener_processes(port: int, process_marker: str) -> dict[int, str]:
    """Return exact provider processes that own a socket listening on port."""
    listener_pids = _listener_pids(port)
    if not listener_pids:
        return {}
    processes = _matching_provider_processes(process_marker)
    return {pid: command for pid, command in processes.items() if pid in listener_pids}


def _stop_orphan_listener(port: int, process_marker: str) -> bool:
    """Stop only exact retired-provider processes proven to own the dedicated listener."""
    matches = _matching_provider_listener_processes(port, process_marker)
    for pid in matches:
        # Re-check both PID identity and listener ownership immediately before signaling.
        if pid not in _matching_provider_listener_processes(port, process_marker):
            continue
        try:
            os.kill(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and _matching_provider_listener_processes(port, process_marker):
        time.sleep(0.25)
    remaining = _matching_provider_listener_processes(port, process_marker)
    if remaining:
        for pid in remaining:
            if pid not in _matching_provider_listener_processes(port, process_marker):
                continue
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline and _matching_provider_listener_processes(port, process_marker):
        time.sleep(0.25)
    return (not _matching_provider_processes(process_marker)
            and not _matching_provider_listener_processes(port, process_marker)
            and not _port_open(port))


def _stop_orphan_runsv(name: str) -> str:
    """Stop only an exact, childless runsv whose service directory is gone."""
    prefix = Path(os.environ.get("PREFIX") or "/data/data/com.termux/files/usr")
    service_dir = prefix / "var" / "service" / name
    if service_dir.exists() or service_dir.is_symlink():
        return name + ": preserved (service directory still exists)"
    matches = []
    try:
        entries = [entry for entry in Path("/proc").iterdir() if entry.name.isdigit()]
    except OSError:
        return name + ": deferred (process table unavailable)"
    for entry in entries:
        try:
            argv = [part.decode("utf-8", "replace") for part in entry.joinpath("cmdline").read_bytes().split(bytes([0])) if part]
            if len(argv) < 3 or Path(argv[0]).name != "runsv" or argv[-1] != name:
                continue
            if not any("/runsv" in part for part in argv[1:-1]):
                continue
            stat = entry.joinpath("stat").read_text(encoding="ascii", errors="ignore")
            close = stat.rfind(")")
            fields = stat[close + 2:].split()
            ppid = int(fields[1]) if len(fields) > 1 else -1
            has_child = False
            for child in entries:
                if child.name == entry.name:
                    continue
                try:
                    child_stat = child.joinpath("stat").read_text(encoding="ascii", errors="ignore")
                    child_close = child_stat.rfind(")")
                    child_fields = child_stat[child_close + 2:].split()
                    if len(child_fields) > 1 and int(child_fields[1]) == int(entry.name):
                        has_child = True
                        break
                except (OSError, ValueError):
                    continue
            if has_child:
                return name + ": preserved (orphan supervisor still has a child)"
            matches.append(int(entry.name))
        except (OSError, ValueError, PermissionError):
            continue
    if not matches:
        return name + ": absent (no orphan supervisor)"
    stopped = []
    for pid in matches:
        try:
            os.kill(pid, signal.SIGTERM)
            stopped.append(pid)
        except (ProcessLookupError, PermissionError):
            pass
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and any((Path("/proc") / str(pid)).exists() for pid in stopped):
        time.sleep(0.1)
    remaining = [pid for pid in stopped if (Path("/proc") / str(pid)).exists()]
    if remaining:
        return name + ": deferred (orphan supervisor did not exit: " + ",".join(map(str, remaining)) + ")"
    return name + ": orphan supervisor retired"


def _retire_service(
    name: str,
    expected: tuple[str, ...] = (),
    port: int | None = None,
    allow_missing_run: bool = False,
    process_marker: str | None = None,
) -> str:
    prefix = Path(os.environ.get("PREFIX") or "/data/data/com.termux/files/usr")
    service_dir = prefix / "var" / "service" / name
    if not service_dir.exists() and not service_dir.is_symlink():
        if port is not None and process_marker:
            if not _stop_orphan_listener(port, process_marker):
                return name + ": deferred (orphan provider process/listener could not be stopped)"
        supervisor = _stop_orphan_runsv(name)
        if "preserved" in supervisor or "deferred" in supervisor:
            return name + ": deferred (" + supervisor + ")"
        if port is not None and process_marker:
            return name + ": absent; listener closed; " + supervisor
        return supervisor
    if service_dir.is_symlink() or not service_dir.is_dir():
        return name + ": preserved (service directory is not a regular directory)"
    run_file = service_dir / "run"
    if run_file.is_symlink():
        return name + ": preserved (run launcher is a symbolic link)"
    source = ""
    if run_file.exists():
        try:
            source = run_file.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            return name + ": preserved (launcher unreadable: " + type(exc).__name__ + ")"
        if expected and not all(token in source for token in expected):
            return name + ": preserved (launcher identity not recognized)"
    elif not allow_missing_run:
        return name + ": preserved (run launcher missing)"
    sv = shutil.which("sv")
    if not sv:
        return name + ": deferred (runit sv unavailable)"
    try:
        status = subprocess.run(
            [sv, "status", name], text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, timeout=10, check=False,
        )
        if "run:" in (status.stdout or ""):
            subprocess.run(
                [sv, "down", name], text=True, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, timeout=60, check=False,
            )
            status = subprocess.run(
                [sv, "status", name], text=True, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, timeout=10, check=False,
            )
            if "down:" not in (status.stdout or "") and port is not None:
                subprocess.run(
                    [sv, "kill", name], text=True, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, timeout=10, check=False,
                )
                status = subprocess.run(
                    [sv, "status", name], text=True, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, timeout=10, check=False,
                )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return name + ": deferred (stop check failed: " + type(exc).__name__ + ")"
    if "down:" not in (status.stdout or ""):
        return name + ": preserved (runit did not confirm down)"
    if port is not None and process_marker:
        if not _stop_orphan_listener(port, process_marker):
            return name + ": deferred (matching provider process or listener remains)"
    if name in {"mythveil-headroom", "mythveil-omniroute"}:
        shutil.rmtree(service_dir)
        if service_dir.exists() or service_dir.is_symlink():
            return name + ": removal could not be verified"
        return name + ": removed (service down and listener closed)"
    backup_dir = Path.home() / ".cache" / "mythveil-jarvis" / "legacy-service-backups"
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = backup_dir / (name + "-service-" + stamp)
    shutil.move(str(service_dir), str(backup))
    if not backup.exists() and not backup.is_symlink():
        return name + ": service directory move could not be verified"
    return name + ": retired; backup=" + str(backup)


def _remove_legacy_integration(name: str) -> str:
    """Permanently remove only the named retired provider installation and its credentials."""
    if name not in {"headroom", "omniroute"}:
        raise ValueError("Unsupported legacy integration name.")
    home = Path.home()
    root = home / ".local" / "share" / "mythveil" / "integrations"
    target = root / name
    if any(path.is_symlink() for path in (
        home / ".local", home / ".local" / "share",
        home / ".local" / "share" / "mythveil", root, target,
    )):
        return name + ": preserved (integration path contains a symlink)"
    if not root.resolve().is_relative_to(home.resolve()):
        return name + ": preserved (integration root escapes the user home)"
    if not target.exists():
        return name + ": integration already absent"
    if not target.is_dir() or not target.resolve().is_relative_to(root.resolve()):
        return name + ": preserved (integration path is not a safe directory)"
    shutil.rmtree(target)
    if target.exists() or target.is_symlink():
        return name + ": integration removal could not be verified"
    return name + ": integration and stored credentials removed"


def inspect_legacy_gateway_state() -> list[dict[str, object]]:
    """Read-only proof of service, process, listener, port and integration retirement."""
    prefix = Path(os.environ.get("PREFIX") or "/data/data/com.termux/files/usr")
    home = Path.home()
    targets = (
        ("headroom", "mythveil-headroom", 8787, "headroom"),
        ("omniroute", "mythveil-omniroute", 20128, "omniroute"),
    )
    results: list[dict[str, object]] = []
    for integration_name, service_name, port, marker in targets:
        service_dir = prefix / "var" / "service" / service_name
        integration_dir = (
            home / ".local" / "share" / "mythveil" / "integrations" / integration_name
        )
        try:
            processes = _matching_provider_processes(marker)
            listeners = _matching_provider_listener_processes(port, marker)
            port_open = _port_open(port)
            service_present = service_dir.exists() or service_dir.is_symlink()
            integration_present = integration_dir.exists() or integration_dir.is_symlink()
            retired = not any((
                service_present, integration_present, processes, listeners, port_open
            ))
            results.append({
                "provider": integration_name,
                "service_present": service_present,
                "service_symlink": service_dir.is_symlink(),
                "integration_present": integration_present,
                "integration_symlink": integration_dir.is_symlink(),
                "process_pids": sorted(processes),
                "listener_pids": sorted(listeners),
                "port_open": port_open,
                "status": "retired" if retired else "deferred",
            })
        except Exception as exc:
            results.append({
                "provider": integration_name,
                "status": "unverified",
                "error": type(exc).__name__,
            })
    return results


def retire_legacy_gateway_services() -> list[str]:
    if os.environ.get("MYTHVEIL_OMNIROUTE_ENABLED") != "0":
        return ["legacy gateway retirement skipped (OmniRoute route not disabled)"]
    if os.environ.get("MYTHVEIL_HEADROOM_ENABLED") != "0":
        return ["legacy gateway retirement skipped (Headroom route not disabled)"]
    # Scope is intentionally limited to the two providers explicitly
    # decommissioned by the operator. Jarvis, agent, creator, admin,
    # watchdog, and gateway services are not retirement targets.
    operations = (
        ("mythveil-headroom", ("MYTHVEIL_HEADROOM_RUN_V1",), 8787, False, "headroom"),
        # Require a real launcher containing both the integration identity and
        # its isolated install path. Missing or ambiguous launchers are preserved.
        ("mythveil-omniroute", ("omniroute", "/integrations/omniroute/"), 20128, False, "omniroute"),
    )
    results = []
    for name, expected, port, allow_missing_run, process_marker in operations:
        try:
            result = _retire_service(
                name, expected, port, allow_missing_run, process_marker
            )
        except Exception as exc:
            result = (name + ": deferred (" + type(exc).__name__ + ": "
                      + str(exc)[:180] + ")")
        results.append(result)
        print("JARVIS_LEGACY_SERVICE " + result, flush=True)
    service_by_name = {item.split(":", 1)[0]: item for item in results}
    for service_name, integration_name in (
        ("mythveil-headroom", "headroom"),
        ("mythveil-omniroute", "omniroute"),
    ):
        status = service_by_name.get(service_name, "")
        if (": removed " in status or ": absent;" in status
                or ": orphan supervisor retired" in status):
            try:
                result = _remove_legacy_integration(integration_name)
            except Exception as exc:
                result = integration_name + ": deferred (" + type(exc).__name__ + ": " + str(exc)[:180] + ")"
        else:
            result = integration_name + ": preserved (service/listener retirement not verified)"
        results.append(result)
        print("JARVIS_LEGACY_INTEGRATION " + result, flush=True)
    return results
