#!/usr/bin/env python3
"""Install the packed TypeScript SDK with one package manager and run the order example.

A registry on the loopback interface serves the packed files, so the installation uses the same commands
and the same optional package selection as a public one. The consumer sees only the tools of its own
runtime: Bun without Node.js and npm, or Node.js and npm without Bun.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[3]
EXAMPLE = ROOT / "examples/quickstart/typescript"
SDK = "@flektor-io/sdk"
RUNTIME_PREFIX = "@flektor-io/runtime-"
MISSING_RUNTIME = "is not installed. Reinstall without --omit=optional"
TIMEOUT_SECONDS = 300


class ConsumerError(RuntimeError):
    """The installed package did not behave as the guide says."""


class Registry:
    """The npm registry protocol, limited to package documents and package files."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.versions: dict[str, dict[str, dict[str, object]]] = {}

    def add_tarball(self, contents: bytes) -> None:
        with tarfile.open(fileobj=io.BytesIO(contents), mode="r:gz") as archive:
            member = archive.extractfile("package/package.json")
            if member is None:
                raise ConsumerError("a package file has no manifest")
            manifest = json.load(member)
        name, version = manifest["name"], manifest["version"]
        self.files[f"{name}/-/{version}.tgz"] = contents
        self.versions.setdefault(name, {})[version] = manifest

    def add_modules(self, root: Path) -> None:
        """Serve installed third-party packages, for a run without a network."""
        for manifest in sorted([*root.glob("*/package.json"), *root.glob("@*/*/package.json")]):
            if manifest.parent.parent.name == "@flektor-io":
                continue
            buffer = io.BytesIO()
            with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
                archive.add(manifest.parent, arcname="package")
            self.add_tarball(buffer.getvalue())

    def document(self, name: str, origin: str) -> dict[str, object] | None:
        versions = self.versions.get(name)
        if versions is None:
            return None
        published = {}
        for version, manifest in versions.items():
            path = f"{name}/-/{version}.tgz"
            digest = base64.b64encode(hashlib.sha512(self.files[path]).digest()).decode()
            published[version] = {
                **manifest,
                "dist": {"tarball": f"{origin}/{path}", "integrity": f"sha512-{digest}"},
            }
        return {"name": name, "dist-tags": {"latest": list(versions)[-1]}, "versions": published}

    @contextmanager
    def serve(self) -> Iterator[str]:
        registry = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                path = unquote(self.path.split("?", 1)[0]).lstrip("/")
                body = registry.files.get(path)
                if body is None:
                    document = registry.document(path, f"http://{self.headers['Host']}")
                    body = None if document is None else json.dumps(document).encode()
                self.send_response(404 if body is None else 200)
                self.send_header("Content-Length", str(len(body or b"{}")))
                self.end_headers()
                self.wfile.write(body or b"{}")

            def log_message(self, format: str, *args: object) -> None:
                del format, args

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


class Consumer:
    """One project outside the repository that has the tools of one runtime."""

    # `npm` starts through `env`, and both package managers can start `sh`.
    TOOLS = {"bun": ("bun", "sh"), "node": ("node", "npm", "env", "sh")}

    def __init__(self, runtime: str, root: Path) -> None:
        self.runtime = runtime
        self.project = root / "project"
        self.tools = root / "bin"
        self.entry = "src/main.ts" if runtime == "bun" else "src/main.mjs"
        (self.project / "src").mkdir(parents=True)
        (root / "home").mkdir()
        self.tools.mkdir()
        for tool in self.TOOLS[runtime]:
            found = shutil.which(tool)
            if found is None:
                raise ConsumerError(f"{tool} is not on PATH")
            (self.tools / tool).symlink_to(Path(found).resolve())
        shutil.copyfile(EXAMPLE / "src/main.ts", self.project / self.entry)
        shutil.copyfile(EXAMPLE / "workflow.yaml", self.project / "workflow.yaml")
        self.environment = {
            "PATH": str(self.tools),
            "HOME": str(root / "home"),
            "FLEKTOR_CACHE_DIR": str(root / "cache"),
            "FLEKTOR_DISABLE_NATIVE_RUNTIME_DOWNLOAD": "1",
        }

    def run(self, *command: str) -> subprocess.CompletedProcess[str]:
        executable = str(self.tools / command[0])
        return subprocess.run(
            [executable, *command[1:]],
            cwd=self.project,
            env=self.environment,
            capture_output=True,
            text=True,
            timeout=TIMEOUT_SECONDS,
            check=False,
        )

    def install(self, origin: str, *, offline: bool) -> None:
        settings = [f"@flektor-io:registry={origin}/"]
        if offline:
            settings.append(f"registry={origin}/")
        (self.project / ".npmrc").write_text("\n".join(settings) + "\n", encoding="utf-8")
        command = ("bun", "add", SDK) if self.runtime == "bun" else ("npm", "install", SDK)
        result = self.run(*command)
        if result.returncode != 0:
            raise ConsumerError(f"{' '.join(command)} failed:\n{result.stdout}{result.stderr}")

    def start(self) -> tuple[subprocess.CompletedProcess[str], int]:
        started = time.monotonic()
        arguments = ("bun", "run", self.entry) if self.runtime == "bun" else ("node", self.entry)
        result = self.run(*arguments)
        return result, round((time.monotonic() - started) * 1000)

    def identity(self) -> dict[str, str]:
        script = "console.log(JSON.stringify([process.execPath, process.versions.bun ?? process.versions.node]))"
        path, version = json.loads(self.run(self.runtime, "-e", script).stdout)
        return {"executable": Path(path).name, "version": version}

    def lock_digest(self) -> str:
        lock = self.project / ("bun.lock" if self.runtime == "bun" else "package-lock.json")
        return hashlib.sha256(lock.read_bytes()).hexdigest()


def verify(runtime: str, packages: Path, modules: Path | None) -> dict[str, object]:
    registry = Registry()
    archives = sorted(packages.glob("*.tgz"))
    for archive in archives:
        registry.add_tarball(archive.read_bytes())
    if SDK not in registry.versions:
        raise ConsumerError(f"{SDK} is not in the package directory")
    if modules is not None:
        registry.add_modules(modules)

    expected = json.loads((EXAMPLE / "expected.json").read_text(encoding="utf-8"))
    with tempfile.TemporaryDirectory(prefix=f"flektor-{runtime}-consumer-") as directory:
        consumer = Consumer(runtime, Path(directory).resolve())
        identity = consumer.identity()
        if identity["executable"] != runtime:
            raise ConsumerError(f"expected {runtime}, but the process is {identity['executable']}")
        with registry.serve() as origin:
            consumer.install(origin, offline=modules is not None)
        times = []
        for _ in range(2):
            result, milliseconds = consumer.start()
            if result.returncode != 0 or json.loads(result.stdout) != expected:
                raise ConsumerError(f"unexpected result:\n{result.stdout}{result.stderr}")
            times.append(milliseconds)

        scope = consumer.project / "node_modules/@flektor-io"
        runtimes = sorted(scope.glob(RUNTIME_PREFIX.split("/")[1] + "*"))
        if len(runtimes) != 1:
            raise ConsumerError(f"expected one native package, found {len(runtimes)}")
        shutil.rmtree(runtimes[0])
        shutil.rmtree(consumer.environment["FLEKTOR_CACHE_DIR"], ignore_errors=True)
        result, _ = consumer.start()
        if result.returncode == 0 or MISSING_RUNTIME not in result.stderr:
            raise ConsumerError(f"a missing native package has no clear message:\n{result.stderr}")

        return {
            "runtime": identity,
            "nativePackage": f"@flektor-io/{runtimes[0].name}",
            "packages": {file.name: hashlib.sha256(file.read_bytes()).hexdigest() for file in archives},
            "lockSha256": consumer.lock_digest(),
            "firstRunMs": times[0],
            "secondRunMs": times[1],
        }


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", choices=sorted(Consumer.TOOLS), required=True)
    parser.add_argument("--packages", type=Path, required=True, help="directory with the packed SDK and runtime")
    parser.add_argument(
        "--modules", type=Path, help="node_modules directory that supplies third-party packages without a network"
    )
    options = parser.parse_args(arguments)
    try:
        report = verify(options.runtime, options.packages, options.modules)
    except (ConsumerError, subprocess.TimeoutExpired) as error:
        print(error, file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
