#!/usr/bin/env python3
"""Pack the npm packages of flektorctl from the CLI builds of every release target."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ROOT / "apps/cli/npm"
SUPPORT = ROOT / "sdk/metadata/inventory/native-host-support.json"
# Size budget of one packed platform package.
MAX_PLATFORM_PACKAGE_BYTES = 40 * 1024 * 1024


class CliNpmError(ValueError):
    pass


def release_targets() -> list[tuple[str, str]]:
    """Return the platform package directory and target triple of each release target."""
    support = json.loads(SUPPORT.read_text(encoding="utf-8"))
    return [
        (target["npmPackage"].replace("@flektor-io/runtime-", "cli-"), target["triple"])
        for target in support["targets"]
        if target.get("release", True)
    ]


def required(path: Path) -> Path:
    if not path.is_file() or not path.stat().st_size:
        raise CliNpmError(f"missing or empty file: {path}")
    return path


def pack(stage: Path, output: Path) -> Path:
    command = [shutil.which("npm") or "npm", "pack", "--json", "--pack-destination", str(output)]
    result = subprocess.run(command, cwd=stage, check=True, capture_output=True, text=True)
    manifest = json.loads((stage / "package.json").read_text(encoding="utf-8"))
    name = manifest["name"].removeprefix("@").replace("/", "-")
    archive = output / f"{name}-{manifest['version']}.tgz"
    packed = {entry["path"] for entry in json.loads(result.stdout)[0]["files"]}
    declared = set(manifest.get("bin", {}).values())
    declared.update(entry for entry in manifest["files"] if (stage / entry).is_file())
    if not declared <= packed:
        raise CliNpmError(f"{archive.name} lacks {sorted(declared - packed)}")
    return required(archive)


def package(
    build_root: Path, notice_root: Path, output: Path, targets: list[tuple[str, str]]
) -> list[Path]:
    output = output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    archives = []
    with tempfile.TemporaryDirectory() as temporary:
        for directory, triple in targets:
            stage = Path(temporary) / directory
            (stage / "bin").mkdir(parents=True)
            binary = "flektorctl.exe" if triple.endswith("-msvc") else "flektorctl"
            shutil.copyfile(required(PACKAGES / directory / "package.json"), stage / "package.json")
            shutil.copyfile(required(ROOT / "LICENSE"), stage / "LICENSE")
            shutil.copyfile(
                required(notice_root / triple / "THIRD-PARTY-NOTICES.txt"),
                stage / "THIRD-PARTY-NOTICES.txt",
            )
            shutil.copyfile(required(build_root / triple / binary), stage / "bin" / binary)
            # Workflow artifacts lose the executable bit.
            (stage / "bin" / binary).chmod(0o755)
            archive = pack(stage, output)
            if archive.stat().st_size > MAX_PLATFORM_PACKAGE_BYTES:
                raise CliNpmError(
                    f"{archive.name} has {archive.stat().st_size} bytes; "
                    f"the budget is {MAX_PLATFORM_PACKAGE_BYTES}"
                )
            print(f"{archive.name}: {archive.stat().st_size} bytes")
            archives.append(archive)
        stage = Path(temporary) / "cli"
        shutil.copytree(PACKAGES / "cli", stage)
        shutil.copyfile(required(ROOT / "LICENSE"), stage / "LICENSE")
        shutil.copyfile(required(ROOT / "THIRD-PARTY-NOTICES.txt"), stage / "THIRD-PARTY-NOTICES.txt")
        (stage / "bin/flektorctl.js").chmod(0o755)
        archives.append(pack(stage, output))
    return archives


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-root", type=Path, default=ROOT / "target/cli-builds")
    parser.add_argument("--notice-root", type=Path, default=ROOT / "target/native-notices/cli")
    parser.add_argument("--output-root", type=Path, default=ROOT / "target/release-artifacts/typescript")
    parser.add_argument("--target", action="append", help="pack only this triple, for a local check")
    arguments = parser.parse_args()
    targets = release_targets()
    if arguments.target:
        targets = [item for item in targets if item[1] in arguments.target]
    try:
        package(arguments.build_root, arguments.notice_root, arguments.output_root, targets)
    except (CliNpmError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"package_cli_npm: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
