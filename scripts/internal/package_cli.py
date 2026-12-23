#!/usr/bin/env python3
"""Package the first-party CLI for each declared release target."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import stat
import tarfile
import tomllib
import zipfile
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
SUPPORT = ROOT / "sdk/metadata/inventory/native-host-support.json"
DEFAULT_BUILD_ROOT = ROOT / "target/cli-builds"
DEFAULT_NOTICE_ROOT = ROOT / "target/native-notices/cli"
DEFAULT_OUTPUT_ROOT = ROOT / "target/release-artifacts/cli"


class CliPackagingError(ValueError):
    pass


class CliPackager:
    def __init__(self, build_root: Path, notice_root: Path, output_root: Path):
        self.build_root = build_root.resolve()
        self.notice_root = notice_root.resolve()
        self.output_root = output_root.resolve()
        self.support = json.loads(SUPPORT.read_text(encoding="utf-8"))
        self.version = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["package"]["version"]

    def package(self) -> dict[str, Any]:
        declared_targets = self.support.get("targets")
        if not isinstance(declared_targets, list):
            raise CliPackagingError("native host support must declare release targets")
        targets = [target for target in declared_targets if target.get("release", True)]
        if not targets:
            raise CliPackagingError("native host support must declare at least one release target")
        triples = [target.get("triple") for target in targets]
        if any(not isinstance(triple, str) or not triple for triple in triples) or len(triples) != len(set(triples)):
            raise CliPackagingError("native host release targets must have unique target triples")
        self.output_root.mkdir(parents=True, exist_ok=True)
        entries = []
        expected = set()
        for target in targets:
            triple = target["triple"]
            expected.add(triple)
            suffix = ".exe" if triple.endswith("-msvc") else ""
            binary = self.build_root / triple / f"flektorctl{suffix}"
            notice = self.notice_root / triple / "THIRD-PARTY-NOTICES.txt"
            if not binary.is_file() or binary.stat().st_size == 0:
                raise CliPackagingError(f"missing or empty flektorctl for {triple}: {binary}")
            if not notice.is_file() or notice.stat().st_size == 0:
                raise CliPackagingError(f"missing or empty third-party notices for {triple}: {notice}")
            files = {
                binary.name: binary,
                "LICENSE": ROOT / "LICENSE",
                "THIRD-PARTY-NOTICES.txt": notice,
            }
            for name, path in files.items():
                if not path.is_file() or path.stat().st_size == 0:
                    raise CliPackagingError(f"required CLI package file is missing or empty: {path}")
            extension = "zip" if suffix else "tar.gz"
            archive = self.output_root / f"flektorctl-{self.version}-{triple}.{extension}"
            self._write_archive(archive, files, windows=bool(suffix))
            entries.append({
                "target": triple,
                "asset": archive.name,
                "bytes": archive.stat().st_size,
                "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
            })

        built_targets = {
            path.name for path in self.build_root.iterdir() if path.is_dir()
        } if self.build_root.is_dir() else set()
        if built_targets != expected:
            raise CliPackagingError(
                f"CLI target build inventory mismatch: missing={sorted(expected - built_targets)}, "
                f"unexpected={sorted(built_targets - expected)}"
            )
        document = {
            "schemaVersion": 1,
            "version": self.version,
            "entries": sorted(entries, key=lambda item: item["target"]),
        }
        manifest_path = self.output_root / "flektorctl-manifest.json"
        manifest_path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return document

    @staticmethod
    def _write_archive(destination: Path, files: dict[str, Path], windows: bool) -> None:
        temporary = destination.with_suffix(destination.suffix + ".tmp")
        if windows:
            with zipfile.ZipFile(temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
                for name, path in sorted(files.items()):
                    info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
                    executable = name == "flektorctl.exe"
                    info.external_attr = (stat.S_IFREG | (0o755 if executable else 0o644)) << 16
                    info.compress_type = zipfile.ZIP_DEFLATED
                    archive.writestr(info, path.read_bytes(), compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
        else:
            with temporary.open("wb") as raw:
                with gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as compressed:
                    with tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive:
                        for name, path in sorted(files.items()):
                            info = tarfile.TarInfo(name)
                            info.size = path.stat().st_size
                            info.mtime = 0
                            info.uid = 0
                            info.gid = 0
                            info.uname = ""
                            info.gname = ""
                            info.mode = 0o755 if name == "flektorctl" else 0o644
                            with path.open("rb") as source:
                                archive.addfile(info, source)
        os.replace(temporary, destination)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-root", type=Path, default=DEFAULT_BUILD_ROOT)
    parser.add_argument("--notice-root", type=Path, default=DEFAULT_NOTICE_ROOT)
    parser.add_argument("--output-root", type=Path, default=DEFAULT_OUTPUT_ROOT)
    arguments = parser.parse_args()
    try:
        document = CliPackager(arguments.build_root, arguments.notice_root, arguments.output_root).package()
    except (CliPackagingError, OSError, KeyError, json.JSONDecodeError, tomllib.TOMLDecodeError) as error:
        parser.exit(1, f"package_cli: {error}\n")
    print(f"packaged flektorctl for {len(document['entries'])} release targets")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
