#!/usr/bin/env python3
"""Create and verify a detached Ed25519 signature for a release artifact inventory."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from publish_plugin_packages import PublicationError, parse_key_expiry, validate_release_roots


ROOTS_PATH = Path(__file__).resolve().parents[2] / "hosting/trust-roots/first-party.json"
MANIFEST_NAME = "release-artifacts.json"
SIGNATURE_NAME = f"{MANIFEST_NAME}.sig"
ED25519_DER_PREFIX = bytes.fromhex("302a300506032b6570032100")


def openssl_executable() -> str:
    return os.environ.get("FLEKTOR_OPENSSL") or shutil.which("openssl") or "openssl"


class ReleaseArtifactError(ValueError):
    pass


class ReleaseArtifactSigner:
    def __init__(self, artifact_root: Path, manifest_path: Path, signature_path: Path):
        self.artifact_root = artifact_root.resolve()
        self.manifest_path = manifest_path.resolve()
        self.signature_path = signature_path.resolve()
        if not self.artifact_root.is_dir():
            raise ReleaseArtifactError(f"artifact root is not a directory: {self.artifact_root}")
        for destination in (self.manifest_path, self.signature_path):
            if not destination.is_relative_to(self.artifact_root):
                raise ReleaseArtifactError("manifest and signature must be inside the artifact root")

    def inventory(self, key_id: str) -> dict[str, Any]:
        if not key_id.strip() or any(character in key_id for character in "\r\n"):
            raise ReleaseArtifactError("release key ID is invalid")
        excluded = {self.manifest_path, self.signature_path}
        entries = []
        for path in sorted(self.artifact_root.rglob("*")):
            if path in excluded:
                continue
            if path.is_symlink():
                raise ReleaseArtifactError(f"release artifact inventory cannot contain symlinks: {path}")
            if not path.is_file():
                continue
            relative = path.relative_to(self.artifact_root).as_posix()
            entries.append({
                "path": relative,
                "bytes": path.stat().st_size,
                "sha256": self._sha256(path),
            })
        if not entries:
            raise ReleaseArtifactError("release artifact inventory is empty")
        basenames = [Path(entry["path"]).name for entry in entries]
        if len(basenames) != len(set(basenames)):
            raise ReleaseArtifactError("release asset names must be unique")
        return {
            "schemaVersion": 1,
            "algorithm": "Ed25519",
            "keyId": key_id,
            "artifacts": entries,
        }

    def sign(self, private_key: Path, key_id: str, trust_roots: Path | None = None) -> dict[str, Any]:
        if not private_key.is_file():
            raise ReleaseArtifactError(f"release private key is missing: {private_key}")
        if trust_roots is not None:
            public_key = self._certified_key(key_id, trust_roots)
            actual_public_key = self._private_key_public_bytes(private_key)
            if actual_public_key != public_key:
                raise ReleaseArtifactError("release private key does not match its certified public key")
        document = self.inventory(key_id)
        payload = self._canonical_json(document)
        with tempfile.TemporaryDirectory(prefix="flektor-release-signature-") as directory:
            temporary = Path(directory)
            input_path = temporary / "manifest.json"
            signature_path = temporary / "manifest.sig"
            input_path.write_bytes(payload)
            self._openssl((
                "pkeyutl", "-sign", "-rawin", "-inkey", str(private_key),
                "-in", str(input_path), "-out", str(signature_path),
            ), "release artifact signing")
            signature = signature_path.read_bytes()
        self.manifest_path.parent.mkdir(parents=True, exist_ok=True)
        self.signature_path.parent.mkdir(parents=True, exist_ok=True)
        self.manifest_path.write_bytes(payload)
        self.signature_path.write_bytes(signature)
        return document

    def verify(
        self,
        public_key: Path | None = None,
        trust_roots: Path | None = None,
    ) -> dict[str, Any]:
        if not self.manifest_path.is_file() or not self.signature_path.is_file():
            raise ReleaseArtifactError("release artifact manifest and signature must both be present")
        try:
            document = json.loads(self.manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ReleaseArtifactError("release artifact manifest is invalid JSON") from error
        if (
            not isinstance(document, dict)
            or document.get("schemaVersion") != 1
            or document.get("algorithm") != "Ed25519"
            or not isinstance(document.get("keyId"), str)
            or not isinstance(document.get("artifacts"), list)
        ):
            raise ReleaseArtifactError("release artifact manifest has an unsupported schema")
        if trust_roots is None and (public_key is None or not public_key.is_file()):
            raise ReleaseArtifactError("verification requires a public key or certified trust roots")
        entries = document["artifacts"]
        if not entries or not all(isinstance(entry, dict) for entry in entries):
            raise ReleaseArtifactError("release artifact manifest has an invalid inventory")
        if any(not isinstance(entry.get("path"), str) for entry in entries):
            raise ReleaseArtifactError("release artifact manifest has an invalid inventory entry")
        names = [Path(entry.get("path", "")).name for entry in entries]
        paths = [entry.get("path") for entry in entries]
        if len(names) != len(set(names)) or len(paths) != len(set(paths)):
            raise ReleaseArtifactError("release artifact files do not match the signed inventory")
        expected_files: set[Path] = set()
        for entry in entries:
            relative = entry.get("path")
            digest = entry.get("sha256")
            byte_count = entry.get("bytes")
            if (
                not isinstance(relative, str)
                or Path(relative).is_absolute()
                or ".." in Path(relative).parts
                or not isinstance(byte_count, int)
                or byte_count < 0
                or not isinstance(digest, str)
                or len(digest) != 64
                or any(character not in "0123456789abcdef" for character in digest)
            ):
                raise ReleaseArtifactError("release artifact manifest has an invalid inventory entry")
            candidate = self.artifact_root / relative
            if not candidate.is_file():
                candidate = self.artifact_root / Path(relative).name
            if candidate.is_symlink() or not candidate.is_file():
                raise ReleaseArtifactError("release artifact files do not match the signed inventory")
            if candidate.stat().st_size != byte_count or self._sha256(candidate) != digest:
                raise ReleaseArtifactError("release artifact files do not match the signed inventory")
            expected_files.add(candidate.resolve())
        actual_files = set()
        for path in self.artifact_root.rglob("*"):
            if path in {self.manifest_path, self.signature_path}:
                continue
            if path.is_symlink():
                raise ReleaseArtifactError(f"release artifact inventory cannot contain symlinks: {path}")
            if path.is_file():
                actual_files.add(path.resolve())
        if actual_files != expected_files:
            raise ReleaseArtifactError("release artifact files do not match the signed inventory")
        with tempfile.TemporaryDirectory(prefix="flektor-release-verify-") as directory:
            temporary = Path(directory)
            if trust_roots is not None:
                key_path = self._write_public_key(
                    self._certified_key(document["keyId"], trust_roots), temporary
                )
            else:
                key_path = public_key
            signature_path = temporary / "manifest.sig"
            signature_path.write_bytes(self.signature_path.read_bytes())
            self._openssl((
                "pkeyutl", "-verify", "-pubin", "-inkey", str(key_path),
                "-rawin", "-in", str(self.manifest_path), "-sigfile", str(signature_path),
            ), "release artifact signature verification")
        return document

    @staticmethod
    def _canonical_json(value: dict[str, Any]) -> bytes:
        return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    @classmethod
    def _certified_key(cls, key_id: str, trust_roots: Path) -> bytes:
        try:
            validate_release_roots(trust_roots)
            document = json.loads(trust_roots.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, PublicationError) as error:
            raise ReleaseArtifactError(str(error)) from error
        release_key = next(
            (item for item in document.get("releaseKeys", []) if item.get("id") == key_id),
            None,
        )
        if release_key is None:
            raise ReleaseArtifactError(f"release key is not certified by a trusted root: {key_id}")
        if release_key.get("status", "active") != "active":
            raise ReleaseArtifactError(f"release key is not active: {key_id}")
        issuer = next(root for root in document["roots"] if root["id"] == release_key["rootId"])
        issuer_expiry = parse_key_expiry(issuer.get("notAfter"), issuer["id"])
        if issuer.get("status", "active") != "active" or (
            issuer_expiry is not None and issuer_expiry <= datetime.now(timezone.utc)
        ):
            raise ReleaseArtifactError(f"release key root is not active: {key_id}")
        expiry = release_key.get("notAfter")
        if not isinstance(expiry, str) or not expiry.endswith("Z"):
            raise ReleaseArtifactError(f"release key certificate requires a UTC expiry: {key_id}")
        try:
            expires_at = datetime.fromisoformat(expiry[:-1] + "+00:00")
            raw_key = base64.b64decode(release_key["publicKey"], validate=True)
        except (ValueError, KeyError, TypeError) as error:
            raise ReleaseArtifactError(f"release key certificate is invalid: {key_id}") from error
        if expires_at <= datetime.now(timezone.utc):
            raise ReleaseArtifactError(f"release key certificate is expired: {key_id}")
        if len(raw_key) != 32:
            raise ReleaseArtifactError(f"release key must be an Ed25519 public key: {key_id}")
        return raw_key

    @staticmethod
    def _private_key_public_bytes(private_key: Path) -> bytes:
        try:
            result = subprocess.run(
                [openssl_executable(), "pkey", "-in", str(private_key), "-pubout", "-outform", "DER"],
                capture_output=True,
                check=False,
            )
        except FileNotFoundError as error:
            raise ReleaseArtifactError("OpenSSL is required for Ed25519 release signatures") from error
        if result.returncode != 0 or not result.stdout.startswith(ED25519_DER_PREFIX):
            raise ReleaseArtifactError("release private key is not a valid Ed25519 PEM key")
        return result.stdout[len(ED25519_DER_PREFIX):]

    @staticmethod
    def _write_public_key(raw_key: bytes, directory: Path) -> Path:
        path = directory / "release-public-key.pem"
        encoded = base64.encodebytes(ED25519_DER_PREFIX + raw_key).decode("ascii")
        path.write_text(
            "-----BEGIN PUBLIC KEY-----\n" + encoded + "-----END PUBLIC KEY-----\n",
            encoding="ascii",
        )
        return path

    @staticmethod
    def _openssl(arguments: tuple[str, ...], operation: str) -> None:
        try:
            result = subprocess.run([openssl_executable(), *arguments], capture_output=True, check=False)
        except FileNotFoundError as error:
            raise ReleaseArtifactError("OpenSSL is required for Ed25519 release signatures") from error
        if result.returncode != 0:
            raise ReleaseArtifactError(f"{operation} failed")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    sign = commands.add_parser("sign")
    verify = commands.add_parser("verify")
    for command in (sign, verify):
        command.add_argument("--root", type=Path, default=Path("target/release-artifacts"))
        command.add_argument("--manifest", type=Path)
        command.add_argument("--signature", type=Path)
    sign.add_argument("--private-key", type=Path, required=True)
    sign.add_argument("--key-id", required=True)
    sign.add_argument("--trust-roots", type=Path)
    verify.add_argument("--public-key", type=Path)
    verify.add_argument("--trust-roots", type=Path)
    arguments = parser.parse_args()
    root = arguments.root.resolve()
    signer = ReleaseArtifactSigner(
        root,
        arguments.manifest or root / MANIFEST_NAME,
        arguments.signature or root / SIGNATURE_NAME,
    )
    try:
        if arguments.command == "sign":
            document = signer.sign(arguments.private_key.resolve(), arguments.key_id, arguments.trust_roots)
            print(f"signed {len(document['artifacts'])} release artifacts with {document['keyId']}")
        else:
            document = signer.verify(arguments.public_key, arguments.trust_roots)
            print(f"verified {len(document['artifacts'])} release artifacts with {document['keyId']}")
    except (OSError, ReleaseArtifactError) as error:
        parser.exit(1, f"sign_release_artifacts: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
