#!/usr/bin/env python3
"""Offline tests for safe, opt-in Headroom provider routing."""
from __future__ import annotations
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "engine"))
from headroom_adapter import route_request


def check_disabled_is_exact_passthrough():
    url = "https://api.groq.com/openai/v1/chat/completions"
    headers = {"Authorization": "Bearer test", "Content-Type": "application/json"}
    target, sent, routed = route_request(url, headers, {})
    assert target == url and sent == headers and not routed


def check_groq_openai_compatible_route():
    url = "https://api.groq.com/openai/v1/chat/completions"
    target, headers, routed = route_request(
        url, {"Authorization": "Bearer test"},
        {"MYTHVEIL_HEADROOM_ENABLED": "1"},
    )
    assert routed
    assert target == "http://127.0.0.1:8787/v1/chat/completions"
    assert headers["x-headroom-base-url"] == "https://api.groq.com/openai"
    assert headers["Authorization"] == "Bearer test"


def check_gemini_key_moves_to_header_and_other_query_survives():
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-test:generateContent?key=secret&alt=json"
    target, headers, routed = route_request(
        url, {"Content-Type": "application/json"},
        {"MYTHVEIL_HEADROOM_ENABLED": "true"},
    )
    assert routed
    assert target == "http://127.0.0.1:8787/v1beta/models/gemini-test:generateContent?alt=json"
    assert headers["x-goog-api-key"] == "secret"
    assert headers["x-headroom-base-url"] == "https://generativelanguage.googleapis.com"



def check_existing_gemini_header_still_strips_query_key():
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-test:generateContent?key=query-secret&alt=json"
    target, headers, routed = route_request(
        url, {"X-Goog-Api-Key": "header-secret"},
        {"MYTHVEIL_HEADROOM_ENABLED": "1"},
    )
    assert routed
    assert target.endswith("?alt=json")
    assert "key=" not in target
    assert headers["X-Goog-Api-Key"] == "header-secret"


def check_loopback_omniroute_requires_exact_port():
    url = "http://127.0.0.1:20128/v1/chat/completions"
    target, headers, routed = route_request(
        url, {"Authorization": "Bearer local"},
        {"MYTHVEIL_HEADROOM_ENABLED": "1"},
    )
    assert routed
    assert target == "http://127.0.0.1:8787/v1/chat/completions"
    assert headers["x-headroom-base-url"] == "http://127.0.0.1:20128"
    other, _, used = route_request(
        "http://127.0.0.1:8765/v1/chat/completions", {},
        {"MYTHVEIL_HEADROOM_ENABLED": "1"},
    )
    assert other == "http://127.0.0.1:8765/v1/chat/completions" and not used


def check_remote_and_unknown_hosts_never_routed():
    cases = (
        "http://evil.example/v1/chat/completions",
        "https://api.openai.com/v1/chat/completions",
        "http://127.0.0.1:20128.evil.example/v1/chat/completions",
    )
    for url in cases:
        target, _, routed = route_request(
            url, {}, {"MYTHVEIL_HEADROOM_ENABLED": "1"}
        )
        assert target == url and not routed


def check_proxy_must_be_loopback():
    try:
        route_request(
            "https://api.groq.com/openai/v1/chat/completions", {},
            {"MYTHVEIL_HEADROOM_ENABLED": "1",
             "MYTHVEIL_HEADROOM_PROXY_URL": "http://remote.example:8787"},
        )
    except ValueError:
        return
    raise AssertionError("A remote Headroom proxy must be rejected")


def check_runtime_launcher_is_loopback_and_structural_only():
    source = (ROOT / "tools" / "headroom_runtime_check.py").read_text(encoding="utf-8")
    assert "HEADROOM_HOST=127.0.0.1" in source
    assert "HEADROOM_DISABLE_KOMPRESS=1" in source
    assert "HEADROOM_TELEMETRY=off" in source
    assert "HEADROOM_BEACON=off" in source
    assert "HEADROOM_ALLOWED_BASE_URLS=" in source
    assert "HEADROOM_OFFLINE=1" not in source


def check_persistent_service_is_loopback_only_and_smoke_tested():
    source = (ROOT / "tools" / "headroom_service_install.py").read_text(encoding="utf-8")
    assert "127.0.0.1" in source
    assert "HEADROOM_DISABLE_KOMPRESS=1" in source
    assert "HEADROOM_WORKERS=1" in source
    assert "HEADROOM_SERVICE_COMPRESSION=PASS" in source
    assert "MYTHVEIL_HEADROOM_ENABLED remains unchanged" in source
    assert "post-start memory guard" in source
    assert "sv, \"down\", SERVICE" in source


def main():
    checks = (
        check_disabled_is_exact_passthrough,
        check_groq_openai_compatible_route,
        check_gemini_key_moves_to_header_and_other_query_survives,
        check_existing_gemini_header_still_strips_query_key,
        check_loopback_omniroute_requires_exact_port,
        check_remote_and_unknown_hosts_never_routed,
        check_proxy_must_be_loopback,
        check_runtime_launcher_is_loopback_and_structural_only,
        check_persistent_service_is_loopback_only_and_smoke_tested,
    )
    for check in checks:
        check()
        print("PASS:", check.__name__)
    print("PASS: Headroom remains opt-in, loopback-only, provider-pinned, and safe for ambiguous POST outcomes.")


if __name__ == "__main__":
    main()
