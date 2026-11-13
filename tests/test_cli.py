from __future__ import annotations

import argparse
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from thor_engine.cli import _parser, main, read_properties

EXAMPLE_FLOWS = Path(__file__).resolve().parents[1] / "examples" / "local-dev"


class ReadPropertiesTests(unittest.TestCase):
    def read(self, text: str) -> dict[str, str]:
        with tempfile.NamedTemporaryFile("w", suffix=".properties", delete=False) as file:
            file.write(text)
        self.addCleanup(os.unlink, file.name)
        return read_properties(Path(file.name))

    def test_reads_settings_and_skips_comments(self) -> None:
        options = self.read("# credentials\nsecurity.protocol = SASL_SSL\n\nsasl.password=a=b\n")

        self.assertEqual(options, {"security.protocol": "SASL_SSL", "sasl.password": "a=b"})

    def test_rejects_lines_without_a_value(self) -> None:
        with self.assertRaisesRegex(ValueError, ":2: expected key=value"):
            self.read("a=1\nbroken\n")


class ParserTests(unittest.TestCase):
    def parse(self, *argv: str, **env: str) -> argparse.Namespace:
        with patch.dict(os.environ, env), redirect_stderr(StringIO()):
            return _parser().parse_args(list(argv))

    def test_environment_provides_defaults(self) -> None:
        args = self.parse(THOR_FLOWS_DIR="/srv/flows", THOR_STORE_TIMEOUT_SECONDS="2.5")

        self.assertEqual(args.flows_dir, Path("/srv/flows"))
        self.assertEqual(args.store_timeout, 2.5)

    def test_bad_numbers_in_the_environment_are_reported(self) -> None:
        with self.assertRaises(SystemExit):
            self.parse("flows", THOR_METRICS_PORT="abc")


class MainTests(unittest.TestCase):
    def test_flows_dir_is_required(self) -> None:
        with patch.dict(os.environ, {}, clear=True), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            main([])

    def test_unreachable_store_ends_with_an_error_code(self) -> None:
        with self.assertLogs("thor_engine", "ERROR"):
            code = main([str(EXAMPLE_FLOWS), "--store-url", "redis://127.0.0.1:1", "--store-timeout", "1"])

        self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
