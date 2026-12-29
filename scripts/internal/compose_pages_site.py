#!/usr/bin/env python3
"""Compose the complete GitHub Pages tree from the documentation and the signed plugin index.

GitHub Pages replaces the whole site on each deployment, so documentation and registry updates must use
this one composition step while they hold the `github-pages` lock. The tool writes only a local directory.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import shutil
import sys
import tarfile
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

from publish_plugin_packages import (
    FIRST_PARTY_ROOTS,
    PublicationError,
    decode_ed25519_public_key,
    parse_key_expiry,
    verify_ed25519,
)

SITE_PATH = "/flektor/"
REGISTRY_PATH = Path("plugin-registry/first-party")
DOCS_ARCHIVE = "flektor-docs.tar.gz"
MANIFEST = "site.json"
RESERVED = (REGISTRY_PATH.parts[0], DOCS_ARCHIVE, MANIFEST)


class SiteError(ValueError):
    """Raised when the composed site must not be deployed."""


class RegistryPair:
    """One index and its detached signature, verified against the trust roots."""

    def __init__(self, directory: Path, keys: list[bytes]) -> None:
        index, signature = directory / "index.json", directory / "index.json.sig"
        if not index.is_file() or not signature.is_file():
            raise SiteError(f"{directory}: the index and its signature must both exist")
        self.index = index.read_bytes()
        self.signature = signature.read_bytes()
        if not any(verify_ed25519(key, self.index, self.signature) for key in keys):
            raise SiteError(f"{directory}: the index signature does not match an active release key")
        document = json.loads(self.index)
        self.sequence = document.get("sequence")
        if document.get("registry") != "official" or type(self.sequence) is not int or self.sequence < 1:
            raise SiteError(f"{directory}: the index has an invalid identity or sequence")


def active_release_keys(roots_path: Path, now: datetime) -> list[bytes]:
    document = json.loads(roots_path.read_text(encoding="utf-8"))

    def is_active(key: dict) -> bool:
        expiry = parse_key_expiry(key.get("notAfter"), str(key.get("id")))
        return key.get("status", "active") == "active" and (expiry is None or expiry > now)

    issuers = {root["id"] for root in document["roots"] if is_active(root)}
    return [
        decode_ed25519_public_key(key["publicKey"], key["id"])
        for key in document.get("releaseKeys", [])
        if key["rootId"] in issuers and is_active(key)
    ]


def newest_pair(directories: list[Path], keys: list[bytes]) -> RegistryPair | None:
    pairs = [RegistryPair(directory, keys) for directory in directories]
    if not pairs:
        return None
    newest = max(pairs, key=lambda pair: pair.sequence)
    if any(pair.sequence == newest.sequence and pair.index != newest.index for pair in pairs):
        raise SiteError(f"two different indexes have sequence {newest.sequence}")
    return newest


class LinkReader(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.links.extend(value for name, value in attrs if name in ("href", "src") and value)


def broken_links(site: Path) -> list[str]:
    """List local links without a target when the site is served below SITE_PATH.

    Rustdoc reports its own unresolved links, copies dead links from the documentation of
    dependencies, and names optional scripts that it did not write. Its pages must only stay below
    SITE_PATH.
    """
    files = {path.relative_to(site).as_posix() for path in site.rglob("*") if path.is_file()}
    broken = []
    for page in sorted(name for name in files if name.endswith(".html")):
        reader = LinkReader()
        reader.feed((site / page).read_text(encoding="utf-8"))
        for link in reader.links:
            url = urlsplit(link)
            if url.scheme or url.netloc or not url.path:
                continue
            path = unquote(url.path)
            if path.startswith("/"):
                if not path.startswith(SITE_PATH):
                    broken.append(f"{page}: {link} leaves the project path")
                    continue
                parts = list(PurePosixPath(path.removeprefix(SITE_PATH)).parts)
            else:
                parts = list(PurePosixPath(page).parent.parts)
                for part in PurePosixPath(path).parts:
                    if part != "..":
                        parts.append(part)
                    elif parts:
                        parts.pop()
                    else:
                        parts = ["..", part]
                        break
            if page.split("/")[1:2] == ["rust"] and parts[:1] != [".."]:
                continue
            target = "/".join(parts)
            if target not in files and f"{target}/index.html".lstrip("/") not in files:
                broken.append(f"{page}: {link} has no target")
    return broken


def archive_docs(docs: Path) -> bytes:
    """Return one reproducible archive. It is the offline copy and the input of the next renewal."""
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive:
            for path in sorted(docs.rglob("*"), key=lambda item: item.relative_to(docs).as_posix()):
                if path.is_file():
                    info = tarfile.TarInfo(path.relative_to(docs).as_posix())
                    info.size = path.stat().st_size
                    info.mode = 0o644
                    with path.open("rb") as source:
                        archive.addfile(info, source)
    return buffer.getvalue()


def restore_docs(published: Path, output: Path) -> None:
    """Unpack the documentation of the deployed site after a digest check."""
    contents = (published / DOCS_ARCHIVE).read_bytes()
    expected = json.loads((published / MANIFEST).read_text(encoding="utf-8")).get("docsSha256")
    if hashlib.sha256(contents).hexdigest() != expected:
        raise SiteError("the published documentation archive does not match the site manifest")
    with tarfile.open(fileobj=io.BytesIO(contents), mode="r:gz") as archive:
        for member in archive:
            path = PurePosixPath(member.name)
            contents = archive.extractfile(member) if member.isreg() else None
            if contents is None or path.is_absolute() or ".." in path.parts or "\\" in member.name:
                raise SiteError(f"the documentation archive has an unsafe entry: {member.name}")
            target = output / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(contents.read())


def compose(
    docs: Path, registries: list[Path], output: Path, roots: Path = FIRST_PARTY_ROOTS, first: bool = False
) -> int | None:
    """Write the complete site and return the sequence of its index."""
    if output.exists() and any(output.iterdir()):
        raise SiteError("the output directory is not empty")
    if not (docs / "index.html").is_file():
        raise SiteError("the documentation has no index.html")
    if used := [name for name in RESERVED if (docs / name).exists()]:
        raise SiteError(f"the documentation uses a reserved name: {used[0]}")
    pair = newest_pair(registries, active_release_keys(roots, datetime.now(timezone.utc)))
    if pair is None and not first:
        raise SiteError("no plugin index was given; pass --before-first-index only if none was ever published")
    if pair is not None and first:
        raise SiteError("a plugin index exists, so --before-first-index is wrong")
    shutil.copytree(docs, output, dirs_exist_ok=True)
    archive = archive_docs(docs)
    (output / DOCS_ARCHIVE).write_bytes(archive)
    if pair is not None:
        target = output / REGISTRY_PATH
        target.mkdir(parents=True)
        (target / "index.json").write_bytes(pair.index)
        (target / "index.json.sig").write_bytes(pair.signature)
    if broken := broken_links(output):
        raise SiteError(f"{len(broken)} broken links, such as {broken[0]}")
    manifest = {
        "docsSha256": hashlib.sha256(archive).hexdigest(),
        "indexSequence": None if pair is None else pair.sequence,
        "indexSha256": None if pair is None else hashlib.sha256(pair.index).hexdigest(),
    }
    (output / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest["indexSequence"]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--docs", type=Path, help="new documentation tree")
    source.add_argument(
        "--published-docs", type=Path, help=f"directory with {DOCS_ARCHIVE} and {MANIFEST} of the deployed site"
    )
    parser.add_argument(
        "--registry", type=Path, action="append", default=[], help="directory with a signed pair; repeatable"
    )
    parser.add_argument("--before-first-index", action="store_true", help="no plugin index was ever published")
    parser.add_argument("--roots", type=Path, default=FIRST_PARTY_ROOTS)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    docs = args.docs
    if docs is None:
        docs = args.output.with_name(args.output.name + "-docs")
        if docs.exists():
            raise SiteError(f"{docs} already exists")
        restore_docs(args.published_docs, docs)
    sequence = compose(docs, args.registry, args.output, args.roots, args.before_first_index)
    print(f"composed the site with plugin index sequence {sequence}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (SiteError, PublicationError, OSError, json.JSONDecodeError, tarfile.TarError) as error:
        print(f"compose_pages_site: {error}", file=sys.stderr)
        raise SystemExit(1)
