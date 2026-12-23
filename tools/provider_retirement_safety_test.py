import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multibot import jarvis_legacy_services as legacy


class ProviderRetirementSafetyTests(unittest.TestCase):
    def test_actual_nul_delimiters_preserve_argv_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp) / "123"
            proc.mkdir()
            (proc / "cmdline").write_bytes(
                b"/data/data/com.termux/files/usr/bin/node\\x00"
                b"/home/user/integrations/omniroute/bin/cli.js\\x00"
                b"serve\\x00"
            )
            self.assertEqual(
                legacy._read_process_cmdline(proc),
                [
                    "/data/data/com.termux/files/usr/bin/node",
                    "/home/user/integrations/omniroute/bin/cli.js",
                    "serve",
                ],
            )

    def test_omniroute_launcher_must_match_all_identity_tokens(self):
        with tempfile.TemporaryDirectory() as tmp:
            service = Path(tmp) / "var" / "service" / "mythveil-omniroute"
            service.mkdir(parents=True)
            (service / "run").write_text("#!/bin/sh\\nexec /usr/bin/unrelated-service\\n")
            with patch.dict(os.environ, {"PREFIX": tmp}), patch.object(legacy.shutil, "which", return_value="sv"):
                result = legacy._retire_service(
                    "mythveil-omniroute",
                    ("omniroute", "/integrations/omniroute/"),
                    20128,
                    False,
                    "omniroute",
                )
            self.assertIn("launcher identity not recognized", result)

    def test_missing_omniroute_launcher_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            service = Path(tmp) / "var" / "service" / "mythveil-omniroute"
            service.mkdir(parents=True)
            with patch.dict(os.environ, {"PREFIX": tmp}), patch.object(legacy.shutil, "which", return_value="sv"):
                result = legacy._retire_service(
                    "mythveil-omniroute",
                    ("omniroute", "/integrations/omniroute/"),
                    20128,
                    False,
                    "omniroute",
                )
            self.assertIn("run launcher missing", result)


if __name__ == "__main__":
    unittest.main(verbosity=2)
