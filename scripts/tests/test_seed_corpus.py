from __future__ import annotations

import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "fuzz"))

from seed_corpus import SecretScanner, SeedCorpus, ZstdRawFrame


class SeedCorpusTests(unittest.TestCase):
    def test_seed_corpus_generator_is_deterministic(self) -> None:
        # Arrange
        first = SeedCorpus()

        # Act
        second = SeedCorpus()

        # Assert
        self.assertEqual(first.files(), second.files())

    def test_seed_corpus_generator_covers_every_fuzz_target(self) -> None:
        # Arrange
        expected = {
            "workflow_json",
            "workflow_yaml",
            "engine_worker_command",
            "engine_requests",
            "connect_json_body",
            "port_bridge_json",
            "plugin_package",
            "pgoutput_decoder",
            "decimal_formula",
        }

        # Act
        targets = {path.parts[0] for path in SeedCorpus().files()}

        # Assert
        self.assertEqual(targets, expected)

    def test_decimal_formula_seeds_cover_arithmetic_rounding_and_roots(self) -> None:
        files = SeedCorpus().files({"decimal_formula"})

        self.assertEqual(
            files,
            {
                Path("decimal_formula/arithmetic"): b"1 + 2",
                Path("decimal_formula/rounding"): b"round(1.2345, 2)",
                Path("decimal_formula/tier2-root"): b"sqrt(4)",
            },
        )

    def test_seed_corpus_is_free_of_secrets(self) -> None:
        # Arrange
        files = SeedCorpus().files()

        # Act
        findings = []
        for path, content in files.items():
            try:
                SecretScanner.assert_clean(str(path), content)
            except ValueError as error:
                findings.append(str(error))

        # Assert
        self.assertEqual(findings, [])

    def test_secret_scanner_rejects_a_private_key_block(self) -> None:
        # Arrange
        content = b"-----BEGIN RSA PRIVATE KEY-----\nMIIB\n"

        # Act
        with self.assertRaises(ValueError) as raised:
            SecretScanner.assert_clean("seed", content)

        # Assert
        self.assertIn("private key", str(raised.exception))

    def test_committed_seed_corpus_matches_the_generator(self) -> None:
        # Arrange
        corpus = SeedCorpus()

        # Act
        differences = corpus.differences()

        # Assert
        self.assertEqual(differences, [])

    def test_zstd_raw_frame_starts_with_the_zstd_magic_number(self) -> None:
        # Arrange
        payload = b"payload"

        # Act
        frame = ZstdRawFrame.encode(payload)

        # Assert
        self.assertEqual(frame[:4], bytes.fromhex("28b52ffd"))
        self.assertTrue(frame.endswith(payload))


if __name__ == "__main__":
    unittest.main()
