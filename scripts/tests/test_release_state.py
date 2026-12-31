#!/usr/bin/env python3
from __future__ import annotations

import base64
import hashlib
import http.server
import io
import json
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import release_state  # noqa: E402

NOW = datetime(2026, 12, 23, tzinfo=timezone.utc)
RUNTIMES = ("@flektor-io/runtime-linux-x64-gnu", "@flektor-io/runtime-win32-x64-msvc")
SDK = "@flektor-io/sdk"
CLI_PLATFORMS = tuple(name.replace("/runtime-", "/cli-") for name in RUNTIMES)
CLI = (*CLI_PLATFORMS, "@flektor-io/cli")
PACKAGES = (*RUNTIMES, *CLI, SDK)


class DisposableRegistry:
    """A local npm registry that only answers the version document."""

    def __init__(self) -> None:
        self.versions: dict[str, bytes] = {}
        self.status = 200
        self.index: dict[str, str] = {}
        self.latest: dict[str, str] = {}
        registry = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                requested = urllib.parse.unquote(self.path).lstrip("/")
                lines = registry.index.get(requested)
                if lines is not None and registry.status == 200:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(lines)))
                    self.end_headers()
                    self.wfile.write(lines.encode())
                    return
                tagged = requested.removeprefix("-/package/").removesuffix("/dist-tags")
                if tagged in registry.latest and registry.status == 200:
                    body = json.dumps({"latest": registry.latest[tagged]}).encode()
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                contents = registry.versions.get(requested)
                status = registry.status if registry.status != 200 else (200 if contents else 404)
                body = b"{}"
                if status == 200:
                    digest = base64.b64encode(hashlib.sha512(contents).digest()).decode()
                    body = json.dumps({"dist": {"integrity": f"sha512-{digest}"}}).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_: object) -> None:
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class ReleaseStateTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        base = Path(temporary.name)
        self.root, self.artifacts, self.state = base / "repo", base / "assets", base / "state"
        self.artifacts.mkdir()
        for path in release_state.FROZEN_INPUTS:
            self._write(path, "{}")
        self._write(
            "sdk/metadata/inventory/native-host-support.json",
            json.dumps({"sdkVersion": "0.1.0", "targets": [{"npmPackage": name} for name in RUNTIMES]}),
        )
        for name in PACKAGES:
            document = {"name": name, "version": "0.1.0"}
            if name == "@flektor-io/cli":
                document["optionalDependencies"] = dict.fromkeys(CLI_PLATFORMS, "0.1.0")
            manifest = json.dumps(document)
            self._write(self._manifest_path(name), manifest)
            with tarfile.open(self.artifacts / self._filename(name), "w:gz") as archive:
                entry = tarfile.TarInfo("package/package.json")
                entry.size = len(manifest)
                archive.addfile(entry, io.BytesIO(manifest.encode()))
        self._git("init", "-q")
        self._git("add", ".")
        self._commit("candidate")
        self._git("tag", "v0.1.0")
        self.registry = DisposableRegistry()
        self.addCleanup(self.registry.close)

    def _write(self, path: str, content: str) -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    def _git(self, *arguments: str) -> None:
        subprocess.run(["git", *arguments], cwd=self.root, check=True, capture_output=True)

    def _commit(self, message: str) -> None:
        self._git("-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "-qm", message)

    @staticmethod
    def _manifest_path(name: str) -> str:
        directory = name.split("/")[1]
        parent = "apps/cli/npm" if name in CLI else "sdk/typescript/packages"
        return f"{parent}/{directory}/package.json"

    @staticmethod
    def _filename(name: str) -> str:
        return f"{name.removeprefix('@').replace('/', '-')}-0.1.0.tgz"

    def _run(self, command: str, *extra: str, now: datetime = NOW) -> str:
        arguments = [command, *extra, "--artifacts", str(self.artifacts)]
        if command not in ("npm-plan", "cargo-plan"):
            arguments += ["--state", str(self.state)]
        return release_state.run(release_state._parser().parse_args(arguments), self.root, now)

    def _freeze(self) -> str:
        return self._run("freeze", "--tag", "v0.1.0", "--mode", "manual")

    def _approve(self) -> None:
        self._freeze()
        self._run("record", "validate", "--evidence", "run 1")
        self._run("record", "approve", "--evidence", "owner")

    def _publish(self, name: str) -> None:
        self.registry.versions[f"{name}/0.1.0"] = (self.artifacts / self._filename(name)).read_bytes()

    def _reconcile(self, now: datetime = NOW) -> str:
        return self._run("reconcile-npm", "--registry", self.registry.url, now=now)

    def _stage_crates(self) -> None:
        for name in release_state.CRATES:
            manifest = f'[package]\nname = "{name}"\nversion = "0.1.0"\n'.encode()
            with tarfile.open(self.artifacts / f"{name}-0.1.0.crate", "w:gz") as archive:
                entry = tarfile.TarInfo(f"{name}-0.1.0/Cargo.toml")
                entry.size = len(manifest)
                archive.addfile(entry, io.BytesIO(manifest))

    def _publish_crate(self, name: str, *, contents: bytes | None = None, yanked: bool = False) -> None:
        contents = contents or (self.artifacts / f"{name}-0.1.0.crate").read_bytes()
        line = {"name": name, "vers": "0.1.0", "cksum": hashlib.sha256(contents).hexdigest(), "yanked": yanked}
        self.registry.index[release_state.index_path(name)] = json.dumps(line) + "\n"

    def _reconcile_cargo(self) -> str:
        return self._run("reconcile-cargo", "--index", self.registry.url)

    def assert_rejected(self, message: str, call, *arguments, **options) -> None:
        with self.assertRaisesRegex(ValueError, message):
            call(*arguments, **options)

    def test_interrupted_publication_resumes_with_the_same_identity(self) -> None:
        self._approve()
        identity = json.loads((self.state / "plan.json").read_text())["digest"]
        self._publish(RUNTIMES[0])

        interrupted = self._reconcile()

        self.assertIn("publish  pending", interrupted)
        self.assertIn(f"pending {self._filename(SDK)}", interrupted)
        self.assertNotIn(f"pending {self._filename(RUNTIMES[0])}", interrupted)
        self._publish(RUNTIMES[1])
        for name in (*CLI, SDK):
            self._publish(name)
        finished = self._reconcile()
        self.assertIn("publish  done", finished)
        self.assertIn(identity, finished)
        self.assertIn("verify   pending", finished)

    def test_plan_lists_the_sdk_after_every_runtime(self) -> None:
        planned = self._run("npm-plan", "--registry", self.registry.url).splitlines()

        self.assertEqual(planned, [self._filename(name) for name in PACKAGES])

    def test_published_version_with_other_contents_stops_the_release(self) -> None:
        self._approve()
        self.registry.versions[f"{SDK}/0.1.0"] = b"other"

        self.assert_rejected("published with other contents", self._reconcile)

    def test_unanswered_registry_is_not_read_as_unpublished(self) -> None:
        self._approve()
        self.registry.status = 503

        self.assert_rejected("HTTP 503", self._reconcile)
        self.assertNotIn("publish", self._journal_stages())

    def test_publication_needs_validation_and_approval(self) -> None:
        self._freeze()

        self.assert_rejected("not approved", self._reconcile)
        self.assert_rejected("needs these stages first: validate", self._run, "record", "approve", "--evidence", "x")
        self.assert_rejected("needs a reference", self._run, "record", "validate", "--evidence", " ")

    def test_expired_validation_stops_approval_and_new_publications(self) -> None:
        self._freeze()
        self._run("record", "validate", "--evidence", "run 1")
        late = NOW + release_state.VALIDITY

        self.assert_rejected("expired", self._run, "record", "approve", "--evidence", "owner", now=late)
        self._run("record", "approve", "--evidence", "owner", now=late - timedelta(seconds=1))
        self.assert_rejected("expired", self._reconcile, late)

    def test_missing_target_and_changed_bytes_are_rejected(self) -> None:
        self._approve()
        runtime = self.artifacts / self._filename(RUNTIMES[0])
        contents = runtime.read_bytes()
        runtime.write_bytes(contents[:-1] + b"\xff")
        self.assert_rejected("bytes differ", self._run, "status")
        runtime.unlink()

        self.assert_rejected("files differ", self._run, "status")

    def test_freeze_needs_the_tagged_clean_checkout_and_its_own_state(self) -> None:
        first = self._freeze()
        self.assertEqual(first, self._freeze())
        self._write("Cargo.lock", "changed")
        self.assert_rejected("uncommitted changes", self._freeze)
        self._git("add", ".")
        self._commit("later")
        self.assert_rejected("not at the release tag", self._freeze)
        self._git("tag", "-f", "v0.1.0")

        self.assert_rejected("another candidate", self._freeze)

    def test_a_crash_before_the_journal_commit_keeps_the_previous_state(self) -> None:
        self._freeze()
        with patch.object(release_state.os, "replace", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                self._run("record", "validate", "--evidence", "run 1")

        self.assertIn("validate pending", self._run("status"))
        self.assertIn("validate done: run 1", self._run("record", "validate", "--evidence", "run 1"))

    def test_a_moved_checkout_and_candidate_keep_their_identity(self) -> None:
        plan = self._freeze()
        for name in ("root", "artifacts", "state"):
            path = getattr(self, name)
            setattr(self, name, path.rename(path.with_name(f"moved-{path.name}")))

        self.assertEqual(self._freeze(), plan)
        self.assertIn("prepare  done", self._run("status"))

    def test_an_unknown_plan_schema_is_rejected(self) -> None:
        self._freeze()
        path = self.state / "plan.json"
        plan = json.loads(path.read_text(encoding="utf-8"))
        plan["candidate"]["schema"] = "flektor.release-plan/v2"
        plan["digest"] = release_state.canonical_digest(plan["candidate"])
        path.write_text(json.dumps(plan), encoding="utf-8")

        self.assert_rejected("unknown schema", self._run, "status")

    def test_edited_plan_and_second_coordinator_are_rejected(self) -> None:
        self._freeze()
        with release_state.coordinator_lock(self.state):
            self.assert_rejected("another coordinator", self._run, "record", "validate", "--evidence", "x")
        path = self.state / "plan.json"
        plan = json.loads(path.read_text())
        plan["candidate"]["mode"] = "workflow"
        path.write_text(json.dumps(plan))

        self.assert_rejected("was edited", self._run, "status")

    def _journal_stages(self) -> dict:
        return json.loads((self.state / "journal.json").read_text())["stages"]

    def test_crates_are_pending_in_dependency_order_until_the_index_has_them(self) -> None:
        self._stage_crates()
        self._approve()
        self._publish_crate("flektor-plugin-sdk")

        status = self._reconcile_cargo()

        pending = [line.split()[-1] for line in status.splitlines() if line.endswith(".crate")]
        self.assertEqual(pending, [f"{name}-0.1.0.crate" for name in release_state.CRATES[1:]])
        self.assertIn("publish  pending", status)

    def _latest_plan(self) -> list[str]:
        arguments = release_state._parser().parse_args(["npm-latest-plan", "--registry", self.registry.url])
        return release_state.run(arguments, self.root, NOW).splitlines()

    def test_cargo_plan_lists_the_missing_crates_in_dependency_order(self) -> None:
        self._stage_crates()
        self._publish_crate("flektor-plugin-sdk")

        planned = self._run("cargo-plan", "--tag", "v0.1.0", "--index", self.registry.url).splitlines()

        self.assertEqual(planned, [f"{name}-0.1.0.crate" for name in release_state.CRATES[1:]])

    def test_latest_plan_moves_only_the_packages_behind_the_release(self) -> None:
        self.registry.latest = {RUNTIMES[0]: "0.1.0", RUNTIMES[1]: "0.0.9", SDK: "0.0.10"}
        self.registry.latest.update(dict.fromkeys(CLI, "0.1.0"))

        planned = self._latest_plan()

        self.assertEqual(planned, [f"{RUNTIMES[1]}@0.1.0", f"{SDK}@0.1.0"])

    def test_latest_never_moves_back_or_to_a_prerelease(self) -> None:
        self.registry.latest = {name: "0.2.0" for name in PACKAGES}
        self.assertEqual(self._latest_plan(), [])
        self.registry.latest = {name: "0.0.9" for name in PACKAGES}
        self._write(
            "sdk/metadata/inventory/native-host-support.json",
            json.dumps({"sdkVersion": "0.1.0-rc.1", "targets": [{"npmPackage": name} for name in RUNTIMES]}),
        )
        for name in PACKAGES:
            document = {"name": name, "version": "0.1.0-rc.1"}
            if name == "@flektor-io/cli":
                document["optionalDependencies"] = dict.fromkeys(CLI_PLATFORMS, "0.1.0-rc.1")
            self._write(self._manifest_path(name), json.dumps(document))

        self.assertEqual(self._latest_plan(), [])

    def test_latest_plan_stops_when_a_package_is_not_published(self) -> None:
        self.assert_rejected("is not published", self._latest_plan)

    def test_a_published_crate_with_other_bytes_stops_the_release(self) -> None:
        self._stage_crates()
        self._approve()
        self._publish_crate("flektor-core", contents=b"other")

        self.assert_rejected("flektor-core@0.1.0 is published with other contents", self._reconcile_cargo)

    def test_a_yanked_crate_stops_the_release(self) -> None:
        self._stage_crates()
        self._approve()
        self._publish_crate("flektor-core", yanked=True)

        self.assert_rejected("flektor-core@0.1.0 was yanked", self._reconcile_cargo)

    def test_an_unanswered_index_records_nothing(self) -> None:
        self._stage_crates()
        self._approve()
        self.registry.status = 503

        self.assert_rejected("HTTP 503", self._reconcile_cargo)
        self.assertNotIn('"cargo"', (self.state / "journal.json").read_text())

    def test_publish_waits_for_both_registries(self) -> None:
        self._stage_crates()
        self._approve()
        for name in PACKAGES:
            self._publish(name)
        self.assertIn("publish  pending", self._reconcile())
        for name in release_state.CRATES:
            self._publish_crate(name)

        finished = self._reconcile_cargo()

        self.assertIn("publish  done: 6 npm packages and 12 crates match the candidate", finished)


if __name__ == "__main__":
    unittest.main()
