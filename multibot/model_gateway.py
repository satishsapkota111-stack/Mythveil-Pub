from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path("/tmp/mythveil-provider-validation")

class ModelGateway:
    """Jarvis-owned direct cloud gateway with Gemini/Groq provider failover."""

    PROVIDERS = ("gemini", "groq")

    @staticmethod
    def _retry_transient(call):
        for attempt in range(2):
            try:
                return call()
            except (TimeoutError, RuntimeError) as exc:
                message = str(exc).casefold()
                transient = any(token in message for token in (
                    "http 503", "service_unavailable", "http 429",
                    "rate_limit", "timed out", "timeout",
                ))
                if attempt or not transient:
                    raise
                time.sleep(1.0)
        raise RuntimeError("Cloud provider transient retry exhausted.")

    def complete(self, prompt: str, provider: str, *, queue_timeout: float = 10,
                 timeout: float = 240, max_completion_tokens: int = 1400) -> str:
        provider = str(provider).strip().casefold()
        if provider == "auto":
            return self.complete_any(
                prompt, queue_timeout=queue_timeout, timeout=timeout,
                max_completion_tokens=max_completion_tokens,
            )["response"]
        if provider not in self.PROVIDERS:
            raise ValueError("Jarvis supports only auto, Gemini and Groq cloud providers.")
        engine_dir = str(ROOT / "engine")
        if engine_dir not in sys.path:
            sys.path.insert(0, engine_dir)
        import intelligence
        if provider == "gemini":
            return self._retry_transient(lambda: intelligence._gemini(
                prompt, queue_timeout=queue_timeout, timeout=timeout,
            ))
        return self._retry_transient(lambda: intelligence._groq(
            prompt, max_completion_tokens=max_completion_tokens,
            queue_timeout=queue_timeout, timeout=timeout,
        ))

    def complete_any(self, prompt: str, *, providers=None, queue_timeout: float = 10,
                     timeout: float = 240, max_completion_tokens: int = 1400) -> dict[str, Any]:
        """Use the first healthy cloud provider; transient failures never block the chain."""
        order = tuple(providers or self.PROVIDERS)
        if not order or len(order) > len(self.PROVIDERS) or any(
            item not in self.PROVIDERS for item in order
        ) or len(set(order)) != len(order):
            raise ValueError("Jarvis provider chain must contain unique supported cloud providers.")
        failures = []
        for provider in order:
            try:
                response = self.complete(
                    prompt, provider, queue_timeout=queue_timeout,
                    timeout=timeout, max_completion_tokens=max_completion_tokens,
                )
                if not isinstance(response, str) or not response.strip():
                    raise RuntimeError("provider_returned_empty_response")
                return {
                    "status": "passed", "provider": provider,
                    "response": response, "failed_providers": failures,
                }
            except Exception as exc:
                code = getattr(exc, "safe_code", None) or getattr(exc, "code", None) or type(exc).__name__
                code = str(code)
                code = code[:80] if code and all(ch.isalnum() or ch in "_.-" for ch in code) else "provider_call_failed"
                failures.append({"provider": provider, "error_code": code})
        return {"status": "failed", "provider": None, "response": None, "failed_providers": failures}

