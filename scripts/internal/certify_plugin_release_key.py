#!/usr/bin/env python3
"""Certify a CI plugin-index signing key with the offline first-party Ed25519 root."""

from __future__ import annotations

import argparse
import base64
import json
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from publish_plugin_packages import PublicationError, release_key_certificate_payload


ED25519_DER_PREFIX = bytes.fromhex("302a300506032b6570032100")


def public_key_bytes(path: Path) -> bytes:
    result = subprocess.run(
        ["openssl", "pkey", "-pubin", "-in", str(path), "-outform", "DER"],
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        raise PublicationError("release public key is not a valid Ed25519 key")
    if not result.stdout.startswith(ED25519_DER_PREFIX):
        raise PublicationError("release public key is not an Ed25519 key")
    raw_key = result.stdout[len(ED25519_DER_PREFIX) :]
    if len(raw_key) != 32:
        raise PublicationError("release public key must contain 32 Ed25519 bytes")
    return raw_key


def certify_release_key(
    *,
    root_id: str,
    key_id: str,
    root_private_key: Path,
    release_public_key: Path,
    not_after: str,
) -> dict[str, str]:
    for label, value in (("root", root_id), ("release key", key_id)):
        if not value or any(character in value for character in "\r\n"):
            raise PublicationError(f"{label} ID is invalid")
    if root_id.casefold().startswith("test-only") or key_id.casefold().startswith("test-only"):
        raise PublicationError("production release key IDs cannot start with test-only")
    try:
        expiry = datetime.strptime(not_after, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError as error:
        raise PublicationError("not-after must use YYYY-MM-DDTHH:MM:SSZ") from error
    if expiry <= datetime.now(timezone.utc):
        raise PublicationError("release key certificate expiry must be in the future")
    key = public_key_bytes(release_public_key)
    payload = release_key_certificate_payload(root_id, key_id, key, expiry)
    with tempfile.TemporaryDirectory(prefix="flektor-release-key-cert-") as temporary_directory:
        payload_path = Path(temporary_directory) / "payload"
        signature_path = Path(temporary_directory) / "signature"
        payload_path.write_bytes(payload)
        result = subprocess.run(
            [
                "openssl",
                "pkeyutl",
                "-sign",
                "-inkey",
                str(root_private_key),
                "-rawin",
                "-in",
                str(payload_path),
                "-out",
                str(signature_path),
            ],
            capture_output=True,
            check=False,
        )
        if result.returncode != 0:
            raise PublicationError("offline trust root could not certify the release key")
        signature = signature_path.read_bytes()
    if len(signature) != 64:
        raise PublicationError("offline trust root returned an invalid Ed25519 signature")
    return {
        "id": key_id,
        "publicKey": base64.b64encode(key).decode("ascii"),
        "rootId": root_id,
        "signature": base64.b64encode(signature).decode("ascii"),
        "status": "active",
        "notAfter": not_after,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root-id", required=True)
    parser.add_argument("--key-id", required=True)
    parser.add_argument("--root-private-key", type=Path, required=True)
    parser.add_argument("--release-public-key", type=Path, required=True)
    parser.add_argument("--not-after", required=True)
    parser.add_argument("--output", type=Path)
    arguments = parser.parse_args(argv)
    try:
        certificate = certify_release_key(
            root_id=arguments.root_id,
            key_id=arguments.key_id,
            root_private_key=arguments.root_private_key,
            release_public_key=arguments.release_public_key,
            not_after=arguments.not_after,
        )
    except (OSError, PublicationError, FileNotFoundError) as error:
        print(str(error), file=sys.stderr)
        return 1
    output = json.dumps(certificate, indent=2) + "\n"
    if arguments.output is None:
        sys.stdout.write(output)
    else:
        arguments.output.write_text(output, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
