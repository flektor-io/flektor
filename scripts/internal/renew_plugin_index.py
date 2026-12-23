#!/usr/bin/env python3
"""Report when the public plugin index expires, and prepare its renewal without a build.

A renewal copies every package record, advances the sequence, and writes new dates. The tool has no
access to a signing key and publishes nothing.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from compose_pages_site import RegistryPair, SiteError, active_release_keys
from fetch_plugin_registry import RegistryFetchError, fetch_previous_generation
from publish_plugin_packages import FIRST_PARTY_ROOTS, MAX_SEQUENCE, PublicationError

VALIDITY = timedelta(days=30)
RENEW_AFTER = timedelta(days=14)
WARN_BEFORE = timedelta(days=7)
URGENT_BEFORE = timedelta(days=2)


class RenewalError(ValueError):
    """Raised when the current generation cannot be renewed safely."""


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _text(value: datetime) -> str:
    return value.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def renewal_state(index: dict, now: datetime) -> tuple[str, timedelta]:
    """Return `current`, `due`, `warning`, `urgent`, or `expired`, and the remaining time."""
    remaining = _instant(index["expiresAt"]) - now
    if remaining <= timedelta(0):
        return "expired", remaining
    if remaining <= URGENT_BEFORE:
        return "urgent", remaining
    if remaining <= WARN_BEFORE:
        return "warning", remaining
    if now - _instant(index["generatedAt"]) >= RENEW_AFTER:
        return "due", remaining
    return "current", remaining


def renew(pair: RegistryPair, now: datetime, floor_sequence: int, floor_sha256: str) -> tuple[bytes, bytes]:
    """Return the next index and its provenance for a pair at or above the accepted floor."""
    digest = "sha256:" + hashlib.sha256(pair.index).hexdigest()
    if pair.sequence < floor_sequence:
        raise RenewalError(f"the index has sequence {pair.sequence}, below the accepted {floor_sequence}")
    if pair.sequence == floor_sequence and digest != "sha256:" + floor_sha256.removeprefix("sha256:"):
        raise RenewalError(f"the index differs from the accepted generation {floor_sequence}")
    if pair.sequence >= MAX_SEQUENCE:
        raise RenewalError("the index has no next sequence")
    index = json.loads(pair.index)
    if now <= _instant(index["generatedAt"]):
        raise RenewalError("the clock is not later than the current generation")
    index.update(sequence=pair.sequence + 1, generatedAt=_text(now), expiresAt=_text(now + VALIDITY))
    provenance = {
        "schema": "flektor.plugin-renewal-provenance/v1",
        "previousIndexSha256": digest,
        "previousSequence": pair.sequence,
    }
    return tuple((json.dumps(value, indent=2) + "\n").encode("utf-8") for value in (index, provenance))


def status(roots: Path, now: datetime) -> int:
    with tempfile.TemporaryDirectory(prefix="flektor-plugin-index-") as temporary:
        directory = Path(temporary) / "current"
        if not fetch_previous_generation(directory):
            print("no public plugin index exists")
            return 0
        pair = RegistryPair(directory, active_release_keys(roots, now))
    state, remaining = renewal_state(json.loads(pair.index), now)
    print(f"plugin index {pair.sequence}: {state}, {remaining / timedelta(days=1):.1f} days remain")
    return 1 if state in ("warning", "urgent", "expired") else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--roots", type=Path, default=FIRST_PARTY_ROOTS)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="read the public index; fail when seven days or less remain")
    prepare = commands.add_parser("prepare", help="write the next unsigned index")
    prepare.add_argument("--current", type=Path, required=True, help="directory with the public signed pair")
    prepare.add_argument("--floor-sequence", type=int, required=True, help="last sequence that you accepted")
    prepare.add_argument("--floor-sha256", required=True, help="SHA-256 of the index with that sequence")
    prepare.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    now = datetime.now(timezone.utc)
    if args.command == "status":
        return status(args.roots, now)
    pair = RegistryPair(args.current, active_release_keys(args.roots, now))
    index, provenance = renew(pair, now, args.floor_sequence, args.floor_sha256)
    args.output.mkdir(parents=True)
    (args.output / "index.json").write_bytes(index)
    (args.output / "provenance.json").write_bytes(provenance)
    print(f"wrote unsigned plugin index {pair.sequence + 1} with SHA-256 {hashlib.sha256(index).hexdigest()}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RenewalError, SiteError, RegistryFetchError, PublicationError, OSError, KeyError, ValueError) as error:
        print(f"renew_plugin_index: {error}", file=sys.stderr)
        raise SystemExit(1)
