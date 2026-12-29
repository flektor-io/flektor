import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


MODULE_PATH = Path(__file__).resolve().parents[1] / "internal/generate_cli_docs.py"
SPEC = importlib.util.spec_from_file_location("generate_cli_docs", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class CliDocumentationTest(unittest.TestCase):
    def test_only_identical_options_shared_by_all_commands_are_deduplicated(self):
        outputs = {
            (): "Usage: flektorctl [OPTIONS]\n\nOptions:\n  --endpoint <URL>\n  --mode <MODE>  [default: root]\n  -h, --help  Print help",
            ("execution",): "Usage: flektorctl execution [OPTIONS]\n\nOptions:\n  --endpoint <URL>\n  --mode <MODE>  [default: execution]\n  -h, --help  Print help",
            ("info",): "Usage: flektorctl info [OPTIONS]\n\nOptions:\n  --endpoint <URL>\n  -h, --help  Print help",
        }
        with patch.object(MODULE, "COMMANDS", list(outputs)), patch.object(
            MODULE, "help_text", side_effect=outputs.__getitem__
        ):
            result = MODULE.document()

        self.assertEqual(result.count("--endpoint <URL>"), 1)
        self.assertEqual(result.count("-h, --help  Print help"), 1)
        self.assertIn("--mode <MODE>  [default: root]", result)
        self.assertIn("--mode <MODE>  [default: execution]", result)
        self.assertIn("options shared by every command", result)
        self.assertNotIn("Options:\n```", result)

    def test_write_updates_the_reference(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "reference.md"
            with patch.object(MODULE, "OUTPUT", output), patch.object(
                MODULE, "document", return_value="# generated\n"
            ), patch.object(sys, "argv", ["generate_cli_docs.py"]):
                MODULE.main()

            self.assertEqual(output.read_text(), "# generated\n")

    def test_check_rejects_a_stale_reference(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "reference.md"
            output.write_text("# stale\n")
            with patch.object(MODULE, "ROOT", root), patch.object(
                MODULE, "OUTPUT", output
            ), patch.object(MODULE, "document", return_value="# generated\n"), patch.object(
                sys, "argv", ["generate_cli_docs.py", "--check"]
            ):
                with self.assertRaises(SystemExit):
                    MODULE.main()


if __name__ == "__main__":
    unittest.main()
