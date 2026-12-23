from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))
import fetch_plugin_registry as fetcher


class FakeResponse:
    def __init__(self, body: bytes, *, status: int = 200, url: str | None = None) -> None:
        self.body = body
        self.status = status
        self.url = url or fetcher.PAGES_INDEX_URL

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def geturl(self) -> str:
        return self.url

    def read(self, amount: int = -1) -> bytes:
        return self.body if amount < 0 else self.body[:amount]


class FetchPluginRegistryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="flektor-registry-fetch-")
        self.addCleanup(self.temporary.cleanup)
        self.output = Path(self.temporary.name) / "registry"
        self.index = self._index(4)
        self.signature = b"s" * fetcher.SIGNATURE_BYTES

    def test_both_404_responses_are_an_explicit_first_generation(self) -> None:
        with patch.object(fetcher, "urlopen", side_effect=self._not_found):
            self.assertFalse(fetcher.fetch_previous_generation(self.output))
        self.assertFalse(self.output.exists())

    def test_existing_pair_is_saved_for_signature_and_sequence_verification(self) -> None:
        with patch.object(
            fetcher,
            "urlopen",
            side_effect=[
                FakeResponse(self.index, url=fetcher.PAGES_INDEX_URL),
                FakeResponse(self.signature, url=fetcher.PAGES_INDEX_URL + ".sig"),
                FakeResponse(
                    self.index,
                    url="https://release-assets.githubusercontent.com/index.json",
                ),
                FakeResponse(
                    self.signature,
                    url="https://release-assets.githubusercontent.com/index.json.sig",
                ),
            ],
        ):
            self.assertTrue(fetcher.fetch_previous_generation(self.output))
        self.assertEqual((self.output / "index.json").read_bytes(), self.index)
        self.assertEqual((self.output / "index.json.sig").read_bytes(), self.signature)

    def test_one_missing_source_uses_the_other_pair(self) -> None:
        for responses in (
            [None, None, self.index, self.signature],
            [self.index, self.signature, None, None],
        ):
            with self.subTest(responses=responses), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "registry"
                with patch.object(fetcher, "_fetch", side_effect=responses) as fetch:
                    self.assertTrue(fetcher.fetch_previous_generation(output))
                self.assertEqual((output / "index.json").read_bytes(), self.index)
                self.assertEqual(
                    [call.args[0] for call in fetch.call_args_list],
                    [
                        fetcher.PAGES_INDEX_URL,
                        fetcher.PAGES_INDEX_URL + ".sig",
                        fetcher.INDEX_URL,
                        fetcher.INDEX_URL + ".sig",
                    ],
                )

    def test_newest_sequence_wins_over_a_stale_source(self) -> None:
        renewed = self._index(5)
        for responses in (
            [renewed, b"r" * 64, self.index, self.signature],
            [self.index, self.signature, renewed, b"r" * 64],
        ):
            with self.subTest(first=responses[0]), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "registry"
                with patch.object(fetcher, "_fetch", side_effect=responses):
                    self.assertTrue(fetcher.fetch_previous_generation(output))
                self.assertEqual((output / "index.json").read_bytes(), renewed)
                self.assertEqual((output / "index.json.sig").read_bytes(), b"r" * 64)

    def test_different_bytes_for_the_newest_sequence_fail_closed(self) -> None:
        conflicting = self._index(4, release="other")
        with patch.object(
            fetcher,
            "_fetch",
            side_effect=[self.index, self.signature, conflicting, self.signature],
        ):
            with self.assertRaisesRegex(fetcher.RegistryFetchError, "disagree"):
                fetcher.fetch_previous_generation(self.output)
        self.assertFalse(self.output.exists())

    def test_an_unreachable_source_fails_closed(self) -> None:
        with patch.object(
            fetcher,
            "_fetch",
            side_effect=[self.index, self.signature, fetcher.RegistryFetchError("failed")],
        ):
            with self.assertRaises(fetcher.RegistryFetchError):
                fetcher.fetch_previous_generation(self.output)
        self.assertFalse(self.output.exists())

    def test_partial_generation_fails_closed(self) -> None:
        with patch.object(
            fetcher,
            "urlopen",
            side_effect=[
                FakeResponse(self.index),
                self._http_404(fetcher.PAGES_INDEX_URL + ".sig"),
            ],
        ):
            with self.assertRaisesRegex(fetcher.RegistryFetchError, "must both exist"):
                fetcher.fetch_previous_generation(self.output)
        self.assertFalse(self.output.exists())

    def test_invalid_identity_or_sequence_is_rejected(self) -> None:
        invalid = json.dumps(
            {"schema": "flektor.plugin-index/v1", "registry": "first-party", "sequence": True}
        ).encode()
        with patch.object(
            fetcher,
            "urlopen",
            side_effect=[FakeResponse(invalid), FakeResponse(self.signature)],
        ):
            with self.assertRaisesRegex(fetcher.RegistryFetchError, "invalid schema"):
                fetcher.fetch_previous_generation(self.output)

    def test_redirect_to_another_host_is_rejected(self) -> None:
        with patch.object(
            fetcher,
            "urlopen",
            return_value=FakeResponse(self.index, url="https://example.com/index.json"),
        ):
            with self.assertRaisesRegex(fetcher.RegistryFetchError, "redirected outside"):
                fetcher.fetch_previous_generation(self.output)

    @staticmethod
    def _index(sequence: int, **extra: str) -> bytes:
        return json.dumps(
            {
                "schema": "flektor.plugin-index/v1",
                "registry": "official",
                "sequence": sequence,
                **extra,
            }
        ).encode()

    @staticmethod
    def _http_404(url: str) -> HTTPError:
        return HTTPError(url, 404, "missing", {}, None)

    def _not_found(self, request: object, timeout: float) -> FakeResponse:
        url = request.full_url
        raise self._http_404(url)


if __name__ == "__main__":
    unittest.main()
