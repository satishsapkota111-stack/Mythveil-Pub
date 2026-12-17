"""Loopback-only Headroom routing for Mythveil cloud-provider requests.

The proxy is opt-in. When unavailable before connection, requests may safely
fall back to their original provider URL; ambiguous or post-connect failures
are never resubmitted.
"""
from __future__ import annotations

import os
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit


def _enabled(env):
    return str(env.get("MYTHVEIL_HEADROOM_ENABLED", "0")).strip().casefold() in {
        "1", "true", "yes", "on"
    }


def _loopback_proxy(value: str) -> str:
    parsed = urlsplit(str(value or "").strip())
    if (
        parsed.scheme != "http"
        or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
        or parsed.username or parsed.password or parsed.query or parsed.fragment
    ):
        raise ValueError("Headroom proxy must be an HTTP loopback URL without credentials or query.")
    return value.rstrip("/")


def route_request(url: str, headers: dict, environ=None):
    """Return (url, headers, routed) for supported providers; never route arbitrary hosts."""
    env = os.environ if environ is None else environ
    clean_headers = dict(headers or {})
    if not _enabled(env):
        return url, clean_headers, False

    source = urlsplit(str(url))
    if source.scheme not in {"http", "https"} or not source.hostname or source.username or source.password:
        return url, clean_headers, False

    host = source.hostname.casefold()
    try:
        source_port = source.port
    except ValueError:
        return url, clean_headers, False

    query = source.query
    if host == "api.groq.com" and source.scheme == "https":
        upstream = "https://api.groq.com/openai"
        path = source.path
        if path.startswith("/openai/"):
            path = path[len("/openai"):]
    elif host == "generativelanguage.googleapis.com" and source.scheme == "https":
        upstream = "https://generativelanguage.googleapis.com"
        path = source.path
        # Gemini accepts x-goog-api-key. Move the key out of the query string
        # before proxying so local access logs cannot accidentally record it.
        query_pairs = parse_qsl(source.query, keep_blank_values=True)
        key_values = [value for key, value in query_pairs if key.casefold() == "key"]
        if len(key_values) > 1:
            return url, clean_headers, False
        if key_values:
            has_header = next(
                (name for name in clean_headers if name.casefold() == "x-goog-api-key"),
                None,
            )
            if not has_header:
                clean_headers["x-goog-api-key"] = key_values[0]
            query = urlencode(
                [(key, value) for key, value in query_pairs if key.casefold() != "key"]
            )
    elif host in {"127.0.0.1", "localhost", "::1"} and source_port == 20128:
        upstream = urlunsplit((source.scheme, source.netloc, "", "", ""))
        path = source.path
    else:
        return url, clean_headers, False

    proxy = _loopback_proxy(
        env.get("MYTHVEIL_HEADROOM_PROXY_URL", "http://127.0.0.1:8787")
    )
    target = urlunsplit(("http", urlsplit(proxy).netloc, path, query, ""))
    clean_headers["x-headroom-base-url"] = upstream
    return target, clean_headers, True
