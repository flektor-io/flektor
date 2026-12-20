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
        self.url = url or fetcher.INDEX_URL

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
        self.index = json.dumps(
            {"schema": "flektor.plugin-index/v1", "registry": "official", "sequence": 4}
        ).encode()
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

    def test_missing_release_pair_falls_back_to_the_pages_mirror(self) -> None:
        with patch.object(
            fetcher,
            "_fetch",
            side_effect=[None, None, self.index, self.signature],
        ) as fetch:
            self.assertTrue(fetcher.fetch_previous_generation(self.output))
        self.assertEqual(fetch.call_args_list[0].args[0], fetcher.INDEX_URL)
        self.assertEqual(fetch.call_args_list[1].args[0], fetcher.INDEX_URL + ".sig")
        self.assertEqual(fetch.call_args_list[2].args[0], fetcher.PAGES_INDEX_URL)
        self.assertEqual(fetch.call_args_list[3].args[0], fetcher.PAGES_INDEX_URL + ".sig")

    def test_partial_generation_fails_closed(self) -> None:
        with patch.object(
            fetcher,
            "urlopen",
            side_effect=[
                FakeResponse(self.index),
                self._http_404(fetcher.INDEX_URL + ".sig"),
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
    def _http_404(url: str) -> HTTPError:
        return HTTPError(url, 404, "missing", {}, None)

    def _not_found(self, request: object, timeout: float) -> FakeResponse:
        url = request.full_url
        raise self._http_404(url)


if __name__ == "__main__":
    unittest.main()
