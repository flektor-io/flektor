#!/usr/bin/env python3
"""Freeze a release candidate and track its stages without publishing anything."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import subprocess
import sys
import tarfile
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from check_first_release_scope import cli_manifests, runtime_manifests
from release_candidate_digests import CandidateDigestError, create_manifest, verify_manifest


ROOT = Path(__file__).resolve().parents[2]
PLAN_SCHEMA = "flektor.release-plan/v1"
MODES = ("manual", "workflow")
STAGES = ("prepare", "validate", "approve", "publish", "verify", "announce")
# These stages are recorded by a person or a job. `prepare` is the frozen plan itself, and
# `publish` follows from what the registry returns.
RECORDED_STAGES = ("validate", "approve", "verify", "announce")
VALIDITY = timedelta(days=14)
SDK_MANIFEST = "sdk/typescript/packages/sdk/package.json"
# Publication order: each crate depends only on the ones before it.
CRATES = (
    "flektor-plugin-sdk",
    "flektor-contracts",
    "flektor-core",
    "flektor-runtime",
    "flektor-host",
    "flektor-sdk",
    "flektor-connector-http",
    "flektor-connector-s3",
    "flektor-connector-decision-table",
    "flektor-infrastructure-identity-oidc",
    "flektor-connector-http-provider",
    "flektor-connector-s3-provider",
    "flektor-cli",
)
FROZEN_INPUTS = (
    "Cargo.lock",
    "rust-toolchain.toml",
    "sdk/typescript/bun.lock",
    "sdk/metadata/inventory/native-host-support.json",
    "plugins/manager/publication-catalog.json",
)
Fetch = Callable[[str], "dict[str, Any] | None"]


class ReleaseStateError(ValueError):
    """Raised when a candidate cannot advance safely."""


def canonical_digest(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _write(path: Path, value: Any) -> None:
    """Replace the file in one step, so an interrupted run leaves the previous state."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


@contextmanager
def coordinator_lock(state: Path) -> Iterator[None]:
    state.mkdir(parents=True, exist_ok=True)
    lock = state / "coordinator.lock"
    try:
        descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError as error:
        raise ReleaseStateError(
            f"another coordinator holds {lock}; remove it only after checking that none is running"
        ) from error
    try:
        os.write(descriptor, str(os.getpid()).encode())
        os.close(descriptor)
        yield
    finally:
        lock.unlink(missing_ok=True)


def _git(root: Path, *arguments: str) -> str:
    result = subprocess.run(
        ["git", *arguments], cwd=root, check=False, capture_output=True, text=True
    )
    if result.returncode != 0:
        raise ReleaseStateError(f"git {arguments[0]} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def freeze(
    root: Path, artifacts: Path, state: Path, *, tag: str, mode: str, now: datetime
) -> dict[str, Any]:
    """Bind the artifacts to a commit. A different candidate needs its own state directory."""
    revision = _git(root, "rev-parse", f"{tag}^{{commit}}")
    if _git(root, "rev-parse", "HEAD") != revision:
        raise ReleaseStateError("the checkout is not at the release tag")
    if _git(root, "status", "--porcelain"):
        raise ReleaseStateError("the checkout has uncommitted changes")
    inventory = create_manifest(artifacts, release_tag=tag, source_revision=revision)
    candidate = {
        "schema": PLAN_SCHEMA,
        "mode": mode,
        "releaseTag": tag,
        "sourceRevision": revision,
        "inputs": {
            path: hashlib.sha256((root / path).read_bytes()).hexdigest() for path in FROZEN_INPUTS
        },
        "artifacts": inventory["artifacts"],
    }
    digest = canonical_digest(candidate)
    plan_path = state / "plan.json"
    if plan_path.exists():
        existing = json.loads(plan_path.read_text(encoding="utf-8"))
        if existing.get("digest") != digest:
            raise ReleaseStateError(
                "this state directory holds another candidate; use a new directory"
            )
        return existing
    plan = {
        "digest": digest,
        "candidate": candidate,
        "frozenAt": now.isoformat(),
        "expiresAt": (now + VALIDITY).isoformat(),
    }
    _write(state / "artifact-digests.json", inventory)
    _write(plan_path, plan)
    return plan


def load(state: Path, artifacts: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Read the plan and its journal, and prove that the artifact bytes did not change."""
    try:
        plan = json.loads((state / "plan.json").read_text(encoding="utf-8"))
        journal_path = state / "journal.json"
        journal = (
            json.loads(journal_path.read_text(encoding="utf-8"))
            if journal_path.exists()
            else {"planDigest": plan["digest"], "stages": {}, "registry": {}}
        )
        candidate = plan["candidate"]
        if candidate["schema"] != PLAN_SCHEMA or canonical_digest(candidate) != plan["digest"]:
            raise ReleaseStateError("the release plan has an unknown schema or was edited")
        if journal["planDigest"] != plan["digest"]:
            raise ReleaseStateError("the journal belongs to another candidate")
    except (OSError, json.JSONDecodeError, KeyError, TypeError) as error:
        raise ReleaseStateError("the release state cannot be read; freeze a candidate first") from error
    verify_manifest(
        artifacts,
        state / "artifact-digests.json",
        release_tag=candidate["releaseTag"],
        source_revision=candidate["sourceRevision"],
    )
    inventory = json.loads((state / "artifact-digests.json").read_text(encoding="utf-8"))
    if inventory["artifacts"] != candidate["artifacts"]:
        raise ReleaseStateError("the artifact inventory differs from the frozen plan")
    return plan, journal


def _require_current(plan: dict[str, Any], now: datetime) -> None:
    if now >= datetime.fromisoformat(plan["expiresAt"]):
        raise ReleaseStateError("the validation evidence expired; validate a new candidate")


def _missing_before(stage: str, journal: dict[str, Any]) -> list[str]:
    earlier = STAGES[1 : STAGES.index(stage)]
    return [name for name in earlier if name not in journal["stages"]]


def record(
    plan: dict[str, Any], journal: dict[str, Any], stage: str, evidence: str, *, now: datetime
) -> None:
    if not evidence.strip():
        raise ReleaseStateError("a stage needs a reference to its evidence")
    missing = _missing_before(stage, journal)
    if missing:
        raise ReleaseStateError(f"{stage} needs these stages first: {', '.join(missing)}")
    if stage in journal["stages"]:
        raise ReleaseStateError(f"{stage} is already recorded")
    if stage in ("validate", "approve"):
        _require_current(plan, now)
    journal["stages"][stage] = {
        "at": now.isoformat(),
        "evidence": evidence.strip(),
        "planDigest": plan["digest"],
    }


def npm_tarballs(root: Path, artifacts: Path) -> list[tuple[str, str, Path]]:
    """List the npm products in publication order: platform packages before their dependents."""
    products = []
    for manifest_path in [*runtime_manifests(root), *cli_manifests(root), SDK_MANIFEST]:
        manifest = json.loads((root / manifest_path).read_text(encoding="utf-8"))
        name, version = manifest["name"], manifest["version"]
        filename = f"{name.removeprefix('@').replace('/', '-')}-{version}.tgz"
        found = [path for path in artifacts.rglob(filename) if path.is_file()]
        if len(found) != 1:
            raise ReleaseStateError(f"expected one {filename}; found {len(found)}")
        with tarfile.open(found[0], "r:gz") as archive:
            member = archive.extractfile("package/package.json")
            packed = json.load(member) if member is not None else {}
        if (packed.get("name"), packed.get("version")) != (name, version):
            raise ReleaseStateError(f"{filename} contains another package")
        products.append((name, version, found[0]))
    return products


def _integrity(path: Path) -> str:
    return "sha512-" + base64.b64encode(hashlib.sha512(path.read_bytes()).digest()).decode()


def npm_registry(base: str) -> Fetch:
    def fetch(path: str) -> dict[str, Any] | None:
        try:
            with urllib.request.urlopen(f"{base.rstrip('/')}/{path}", timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise ReleaseStateError(f"the registry answered HTTP {error.code}") from error
        except (OSError, json.JSONDecodeError) as error:
            raise ReleaseStateError("the registry state is unknown") from error

    return fetch


def reconcile_npm(root: Path, artifacts: Path, fetch: Fetch) -> tuple[list[str], list[Path]]:
    """Return the published packages and the tarballs that still have to be published.

    A version with other contents, or a registry that does not answer, stops the release.
    """
    published, missing = [], []
    for name, version, tarball in npm_tarballs(root, artifacts):
        metadata = fetch(f"{urllib.parse.quote(name, safe='@')}/{version}")
        if metadata is None:
            missing.append(tarball)
        elif metadata.get("dist", {}).get("integrity") != _integrity(tarball):
            raise ReleaseStateError(f"{name}@{version} is published with other contents")
        else:
            published.append(f"{name}@{version}")
    return published, missing


def _release_version(value: str) -> tuple[int, ...] | None:
    """Read a final version. A prerelease has no place in `latest`."""
    parts = value.split(".")
    if len(parts) != 3 or not all(part.isascii() and part.isdigit() for part in parts):
        return None
    return tuple(int(part) for part in parts)


def npm_latest_plan(root: Path, fetch: Fetch) -> list[str]:
    """List the packages whose `latest` tag is behind this release, with the SDK last."""
    behind = []
    for manifest_path in [*runtime_manifests(root), *cli_manifests(root), SDK_MANIFEST]:
        manifest = json.loads((root / manifest_path).read_text(encoding="utf-8"))
        name, version = manifest["name"], manifest["version"]
        release = _release_version(version)
        if release is None:
            continue
        tags = fetch(f"-/package/{urllib.parse.quote(name, safe='@')}/dist-tags")
        if tags is None:
            raise ReleaseStateError(f"{name} is not published")
        latest = _release_version(tags.get("latest", ""))
        if latest is None or latest < release:
            behind.append(f"{name}@{version}")
    return behind


def index_path(name: str) -> str:
    """Locate a package of four or more characters in a sparse Cargo index."""
    return f"{name[:2]}/{name[2:4]}/{name}"


def cargo_index(base: str) -> Callable[[str], list[dict[str, Any]]]:
    def fetch(name: str) -> list[dict[str, Any]]:
        request = urllib.request.Request(
            f"{base.rstrip('/')}/{index_path(name)}", headers={"User-Agent": "flektor-release-state"}
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return [json.loads(line) for line in response.read().decode("utf-8").splitlines() if line]
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return []
            raise ReleaseStateError(f"the index answered HTTP {error.code}") from error
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ReleaseStateError("the index state is unknown") from error

    return fetch


def reconcile_cargo(
    artifacts: Path, version: str, fetch: Callable[[str], list[dict[str, Any]]]
) -> tuple[list[str], list[Path]]:
    """Return the published crates and the archives that still have to be published.

    A crate that the index does not show yet stays pending, so its dependents must wait.
    A version with other contents, a yanked version, or an index that does not answer stops the release.
    """
    published, missing = [], []
    for name in CRATES:
        filename = f"{name}-{version}.crate"
        found = [path for path in artifacts.rglob(filename) if path.is_file()]
        if len(found) != 1:
            raise ReleaseStateError(f"expected one {filename}; found {len(found)}")
        entry = next((line for line in fetch(name) if line.get("vers") == version), None)
        if entry is None:
            missing.append(found[0])
        elif entry.get("cksum") != hashlib.sha256(found[0].read_bytes()).hexdigest():
            raise ReleaseStateError(f"{name}@{version} is published with other contents")
        elif entry.get("yanked"):
            raise ReleaseStateError(f"{name}@{version} was yanked")
        else:
            published.append(f"{name}@{version}")
    return published, missing


def _finish_publication(
    plan: dict[str, Any], journal: dict[str, Any], artifacts: Path, now: datetime
) -> None:
    """Record `publish` when every registry of the candidate holds all of its packages."""
    channels = [("registry", "npm packages")]
    if any(artifacts.rglob("*.crate")):
        channels.append(("cargo", "crates"))
    if any(not journal.get(key) or journal[key]["missing"] for key, _ in channels):
        return
    counts = " and ".join(f"{len(journal[key]['published'])} {label}" for key, label in channels)
    journal["stages"].setdefault(
        "publish",
        {"at": now.isoformat(), "evidence": f"{counts} match the candidate", "planDigest": plan["digest"]},
    )


def render_status(plan: dict[str, Any], journal: dict[str, Any], now: datetime) -> str:
    candidate = plan["candidate"]
    lines = [
        f"candidate {candidate['releaseTag']} at {candidate['sourceRevision']} ({candidate['mode']})",
        f"plan {plan['digest']}",
        f"artifacts {len(candidate['artifacts'])}, evidence valid until {plan['expiresAt']}",
    ]
    if now >= datetime.fromisoformat(plan["expiresAt"]):
        lines.append("the validation evidence expired")
    lines.append(f"{'prepare':<9}done")
    for stage in STAGES[1:]:
        entry = journal["stages"].get(stage)
        lines.append(f"{stage:<9}{'done: ' + entry['evidence'] if entry else 'pending'}")
    for key, label in (("registry", "npm"), ("cargo", "cargo")):
        registry = journal.get(key)
        if registry:
            lines.append(f"{label}: {len(registry['published'])} published, {len(registry['missing'])} pending")
            lines.extend(f"  pending {name}" for name in registry["missing"])
    return "\n".join(lines)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name: str, help_text: str, *, state: bool = True) -> argparse.ArgumentParser:
        added = commands.add_parser(name, help=help_text)
        added.add_argument("--artifacts", type=Path, required=True, help="directory of the candidate")
        if state:
            added.add_argument("--state", type=Path, required=True, help="directory of the release state")
        return added

    frozen = command("freeze", "bind the artifacts to the release tag")
    frozen.add_argument("--tag", required=True)
    frozen.add_argument("--mode", choices=MODES, required=True)
    command("status", "show the stages and what is pending")
    recorded = command("record", "record a finished stage and its evidence")
    recorded.add_argument("stage", choices=RECORDED_STAGES)
    recorded.add_argument("--evidence", required=True)
    reconciled = command("reconcile-npm", "compare the approved candidate with the registry")
    reconciled.add_argument("--registry", default="https://registry.npmjs.org")
    crates = command("reconcile-cargo", "compare the approved candidate with the Cargo index")
    crates.add_argument("--index", default="https://index.crates.io")
    planned = command("npm-plan", "print the tarballs that npm does not have yet", state=False)
    planned.add_argument("--registry", default="https://registry.npmjs.org")
    cargo_planned = command("cargo-plan", "print the crates that crates.io does not have yet", state=False)
    cargo_planned.add_argument("--tag", required=True)
    cargo_planned.add_argument("--index", default="https://index.crates.io")
    latest = commands.add_parser("npm-latest-plan", help="print the npm packages whose latest tag is behind")
    latest.add_argument("--registry", default="https://registry.npmjs.org")
    return parser


def run(arguments: argparse.Namespace, root: Path, now: datetime) -> str:
    if arguments.command == "npm-plan":
        _, missing = reconcile_npm(root, arguments.artifacts, npm_registry(arguments.registry))
        return "\n".join(path.name for path in missing)
    if arguments.command == "cargo-plan":
        version = arguments.tag.removeprefix("v")
        _, missing = reconcile_cargo(arguments.artifacts, version, cargo_index(arguments.index))
        return "\n".join(path.name for path in missing)
    if arguments.command == "npm-latest-plan":
        return "\n".join(npm_latest_plan(root, npm_registry(arguments.registry)))
    if arguments.command == "status":
        plan, journal = load(arguments.state, arguments.artifacts)
        return render_status(plan, journal, now)
    with coordinator_lock(arguments.state):
        if arguments.command == "freeze":
            plan = freeze(
                root,
                arguments.artifacts,
                arguments.state,
                tag=arguments.tag,
                mode=arguments.mode,
                now=now,
            )
            return f"frozen {plan['digest']}"
        plan, journal = load(arguments.state, arguments.artifacts)
        if arguments.command == "record":
            record(plan, journal, arguments.stage, arguments.evidence, now=now)
        else:
            if "approve" not in journal["stages"]:
                raise ReleaseStateError("the candidate is not approved")
            if arguments.command == "reconcile-cargo":
                key = "cargo"
                version = plan["candidate"]["releaseTag"].removeprefix("v")
                published, missing = reconcile_cargo(
                    arguments.artifacts, version, cargo_index(arguments.index)
                )
            else:
                key = "registry"
                published, missing = reconcile_npm(
                    root, arguments.artifacts, npm_registry(arguments.registry)
                )
            if missing:
                _require_current(plan, now)
            journal[key] = {"published": published, "missing": [path.name for path in missing]}
            _finish_publication(plan, journal, arguments.artifacts, now)
        _write(arguments.state / "journal.json", journal)
        return render_status(plan, journal, now)


def main() -> int:
    arguments = _parser().parse_args()
    try:
        output = run(arguments, ROOT, datetime.now(timezone.utc))
    except (ReleaseStateError, CandidateDigestError) as error:
        print(f"release_state: {error}", file=sys.stderr)
        return 1
    if output:
        print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
