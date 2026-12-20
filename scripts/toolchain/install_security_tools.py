#!/usr/bin/env python3
"""Install checksum-pinned local security tools into an ignored target directory."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import tarfile
import tempfile
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
PINS = ROOT / "scripts/toolchain/security-tools.json"


def platform_key() -> str:
    system = platform.system().lower()
    machine = platform.machine().lower()
    normalized = {"aarch64": "arm64", "arm64": "arm64", "x86_64": "x64", "amd64": "x64"}.get(machine)
    if system == "darwin" and normalized == "arm64":
        return "darwin-arm64"
    if system == "linux" and normalized in {"arm64", "x64"}:
        return "linux-{}".format(normalized)
    raise RuntimeError("security tool binaries are not pinned for this platform")


def install(tool: str, destination: Path, key: str) -> None:
    document = json.loads(PINS.read_text(encoding="utf-8"))
    entry = document["tools"][tool]
    asset = entry["assets"].get(key)
    if asset is None:
        raise RuntimeError("{} has no pinned binary for {}".format(tool, key))
    destination.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="flektor-security-tool-") as temporary:
        archive = Path(temporary) / "tool.tar.gz"
        digest = hashlib.sha256()
        with urllib.request.urlopen(asset["url"], timeout=60) as response, archive.open("wb") as output:
            while chunk := response.read(1024 * 1024):
                digest.update(chunk)
                output.write(chunk)
        if digest.hexdigest() != asset["sha256"]:
            raise RuntimeError("{} release archive SHA-256 did not match its pin".format(tool))
        with tarfile.open(archive, "r:gz") as bundle:
            member = next((item for item in bundle.getmembers() if Path(item.name).name == tool and item.isfile()), None)
            if member is None:
                raise RuntimeError("{} release archive did not contain its executable".format(tool))
            stream = bundle.extractfile(member)
            if stream is None:
                raise RuntimeError("{} release executable could not be read".format(tool))
            executable = destination / tool
            executable.write_bytes(stream.read())
            executable.chmod(0o755)
    print("Installed {} {} at {}".format(tool, entry["version"], destination / tool))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, default=ROOT / "target/tools/security")
    parser.add_argument("tools", nargs="*", choices=("actionlint", "gitleaks", "zizmor", "trivy"))
    arguments = parser.parse_args()
    key = platform_key()
    for tool in arguments.tools or ("actionlint", "gitleaks", "zizmor"):
        install(tool, arguments.destination, key)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
