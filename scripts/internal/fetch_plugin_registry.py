#!/usr/bin/env python3
"""Fetch the previous public first-party registry generation for anti-rollback checks."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


INDEX_URL = "https://github.com/flektor-io/flektor/releases/latest/download/index.json"
PAGES_INDEX_URL = (
    "https://flektor-io.github.io/flektor/"
    "plugin-registry/first-party/index.json"
)
# Renewals update only Pages. The index in a release is a snapshot of its publication day.
INDEX_URLS = (PAGES_INDEX_URL, INDEX_URL)
MAX_INDEX_BYTES = 16 * 1024 * 1024
SIGNATURE_BYTES = 64
USER_AGENT = "flektor-release-registry-bootstrap/1.0"


class RegistryFetchError(ValueError):
    """Raised when the current public registry generation cannot be trusted."""


def _fetch(url: str, maximum_bytes: int) -> bytes | None:
    request = Request(url, headers={"Accept": "application/json", "User-Agent": USER_AGENT})
    try:
        with urlopen(request, timeout=20) as response:
            final_url = urlsplit(response.geturl())
            expected_url = urlsplit(url)
            if (
                final_url.scheme != "https"
                or final_url.port != expected_url.port
                or (
                    final_url.hostname != expected_url.hostname
                    and not (
                        expected_url.hostname == "github.com"
                        and "/releases/latest/download/" in expected_url.path
                        and final_url.hostname
                        in {"release-assets.githubusercontent.com", "objects.githubusercontent.com"}
                    )
                )
            ):
                raise RegistryFetchError("public registry response redirected outside its HTTPS host")
            if response.status == 404:
                return None
            if response.status != 200:
                raise RegistryFetchError(
                    f"public registry request returned HTTP {response.status}"
                )
            body = response.read(maximum_bytes + 1)
    except HTTPError as error:
        if error.code == 404:
            return None
        raise RegistryFetchError(
            f"public registry request failed with HTTP {error.code}"
        ) from error
    except (URLError, TimeoutError, OSError) as error:
        raise RegistryFetchError("public registry request failed") from error
    if len(body) > maximum_bytes:
        raise RegistryFetchError("public registry response exceeds its size limit")
    return body


def _fetch_generation(index_url: str) -> tuple[int, bytes, bytes] | None:
    index_bytes = _fetch(index_url, MAX_INDEX_BYTES)
    signature_bytes = _fetch(index_url + ".sig", SIGNATURE_BYTES)
    if index_bytes is None and signature_bytes is None:
        return None
    if index_bytes is None or signature_bytes is None:
        raise RegistryFetchError("public registry index and signature must both exist")
    if not index_bytes or len(signature_bytes) != SIGNATURE_BYTES:
        raise RegistryFetchError("public registry index or Ed25519 signature has an invalid size")
    try:
        index = json.loads(index_bytes)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RegistryFetchError("public registry index is not valid JSON") from error
    if (
        not isinstance(index, dict)
        or index.get("schema") != "flektor.plugin-index/v1"
        or index.get("registry") != "official"
        or not isinstance(index.get("sequence"), int)
        or isinstance(index.get("sequence"), bool)
        or index["sequence"] <= 0
    ):
        raise RegistryFetchError("public registry index has an invalid schema, identity, or sequence")
    return index["sequence"], index_bytes, signature_bytes


def fetch_previous_generation(output_directory: Path) -> bool:
    """Save the newest public pair. Return False only when every URL returns 404.

    A request failure at any URL stops the fetch, because an unread source can hold a newer
    generation. The caller verifies the signature before it trusts the sequence.
    """
    generations = [
        generation for url in INDEX_URLS if (generation := _fetch_generation(url)) is not None
    ]
    if not generations:
        return False
    sequence, index_bytes, signature_bytes = max(generations, key=lambda generation: generation[0])
    if any(
        other_sequence == sequence and other_bytes != index_bytes
        for other_sequence, other_bytes, _ in generations
    ):
        raise RegistryFetchError("public registry sources disagree about the newest generation")
    if output_directory.exists() and any(output_directory.iterdir()):
        raise RegistryFetchError("previous registry output directory is not empty")
    output_directory.mkdir(parents=True, exist_ok=True)
    (output_directory / "index.json").write_bytes(index_bytes)
    (output_directory / "index.json.sig").write_bytes(signature_bytes)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    arguments = parser.parse_args()
    try:
        existing = fetch_previous_generation(arguments.output_dir)
    except (RegistryFetchError, OSError) as error:
        parser.exit(1, f"fetch_plugin_registry: {error}\n")
    if existing:
        print("downloaded the existing public plugin registry generation")
    else:
        print("no public plugin registry generation exists; this is the explicit first generation")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
