import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multibot import jarvis_legacy_services as legacy


class ProviderRetirementHardeningTests(unittest.TestCase):
    def test_actual_nul_delimited_argv(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = Path(tmp) / "123"
            proc.mkdir()
            (proc / "cmdline").write_bytes(
                b"/usr/bin/node\\x00"
                b"/home/user/integrations/omniroute/bin/cli.js\\x00"
                b"serve\\x00"
            )
            self.assertEqual(
                legacy._read_process_cmdline(proc),
                ["/usr/bin/node", "/home/user/integrations/omniroute/bin/cli.js", "serve"],
            )

    def test_only_processes_owning_dedicated_listener_are_candidates(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            unrelated, listener = root / "111", root / "222"
            unrelated.mkdir()
            listener.mkdir()
            for proc in (unrelated, listener):
                (proc / "cmdline").write_bytes(
                    b"/usr/bin/node\\x00/home/user/integrations/omniroute/bin/cli.js\\x00serve\\x00"
                )
            original_iterdir = Path.iterdir
            def fake_iterdir(path):
                if path == Path("/proc"):
                    return iter((unrelated, listener))
                return original_iterdir(path)
            with patch.object(legacy, "_listener_pids", return_value={222}), \\
                 patch.object(Path, "iterdir", fake_iterdir):
                matches = legacy._matching_provider_listener_processes(20128, "omniroute")
            self.assertEqual(set(matches), {222})

    def test_symlink_service_directory_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            prefix = root / "prefix"
            services = prefix / "var" / "service"
            services.mkdir(parents=True)
            outside = root / "outside"
            outside.mkdir()
            (outside / "run").write_text("#!/bin/sh\\n# omniroute /integrations/omniroute/\\n")
            (services / "mythveil-omniroute").symlink_to(outside, target_is_directory=True)
            with patch.dict(os.environ, {"PREFIX": str(prefix)}):
                result = legacy._retire_service(
                    "mythveil-omniroute",
                    ("omniroute", "/integrations/omniroute/"),
                    20128, False, "omniroute",
                )
            self.assertIn("service directory is not a regular directory", result)
            self.assertTrue(outside.exists())

    def test_missing_launcher_is_preserved(self):
        with tempfile.TemporaryDirectory() as tmp:
            prefix = Path(tmp) / "prefix"
            service = prefix / "var" / "service" / "mythveil-omniroute"
            service.mkdir(parents=True)
            with patch.dict(os.environ, {"PREFIX": str(prefix)}):
                result = legacy._retire_service(
                    "mythveil-omniroute",
                    ("omniroute", "/integrations/omniroute/"),
                    20128, False, "omniroute",
                )
            self.assertIn("run launcher missing", result)


if __name__ == "__main__":
    unittest.main(verbosity=2)
