import sys
import types
import unittest
from unittest.mock import patch

from multibot.model_gateway import ModelGateway


class DirectProviderGatewayTests(unittest.TestCase):
    def test_only_gemini_and_groq_are_supported(self):
        self.assertEqual(ModelGateway.PROVIDERS, ("gemini", "groq"))
        with self.assertRaises(ValueError):
            ModelGateway().complete("test", "omniroute")

    def test_transient_gemini_failure_retries_then_fails_over_to_groq(self):
        calls = {"gemini": 0, "groq": 0}
        def gemini(*args, **kwargs):
            calls["gemini"] += 1
            raise RuntimeError("HTTP 503 service_unavailable")
        def groq(*args, **kwargs):
            calls["groq"] += 1
            return "groq response"
        fake = types.ModuleType("intelligence")
        fake._gemini = gemini
        fake._groq = groq
        with patch.dict(sys.modules, {"intelligence": fake}), \
             patch("multibot.model_gateway.time.sleep"):
            result = ModelGateway().complete_any("prompt")
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["provider"], "groq")
        self.assertEqual(result["response"], "groq response")
        self.assertEqual(calls, {"gemini": 2, "groq": 1})
        self.assertEqual(result["failed_providers"], [
            {"provider": "gemini", "error_code": "RuntimeError"}
        ])

    def test_provider_order_rejects_unknown_or_duplicate_names(self):
        gateway = ModelGateway()
        for order in (("omniroute",), ("gemini", "gemini"), ("headroom", "groq")):
            with self.assertRaises(ValueError):
                gateway.complete_any("prompt", providers=order)


if __name__ == "__main__":
    unittest.main(verbosity=2)
