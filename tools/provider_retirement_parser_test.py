import tempfile
import unittest
from pathlib import Path

from multibot.jarvis_legacy_services import _read_process_cmdline


class ProcessCmdlineParserTests(unittest.TestCase):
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
                _read_process_cmdline(proc),
                [
                    "/data/data/com.termux/files/usr/bin/node",
                    "/home/user/integrations/omniroute/bin/cli.js",
                    "serve",
                ],
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
