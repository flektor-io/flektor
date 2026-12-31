#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
HOST_BIN = ROOT / "target" / "debug" / "flektor-conformance-host"
CONTROL_BIN = ROOT / "target" / "debug" / "flektorctl"
GATEWAY_BIN = ROOT / "target" / "debug" / "flektor-sdk-gateway"
TOKEN = "flektor-sdk-playground-token-0000000000000000000000000000000000000"
READINESS_TIMEOUT_SECONDS = 60.0


def build_host() -> None:
    subprocess.run(
        [
            "cargo",
            "build",
            "--locked",
            "-p",
            "flektor-cli",
            "-p",
            "flektor-app-conformance-host",
            "--bin",
            "flektorctl",
            "--bin",
            "flektor-conformance-host",
            "--bin",
            "flektor-sdk-gateway",
        ],
        cwd=ROOT,
        check=True,
    )


def wait_for_readiness(
    path: Path, process: subprocess.Popen[bytes]
) -> dict[str, str]:
    deadline = time.monotonic() + READINESS_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stderr = process.stderr.read().decode("utf-8", errors="replace") if process.stderr else ""
            raise RuntimeError(
                f"conformance host exited with {process.returncode}: {stderr.strip()}"
            )
        if path.is_file():
            try:
                readiness = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                readiness = None
            if isinstance(readiness, dict) and (
                readiness.get("http_endpoint") or readiness.get("endpoint")
            ):
                return readiness
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for host readiness: {path}")


def stop_host(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def run(language: str, command: list[str]) -> int:
    if not command:
        raise ValueError("a command is required after --")
    if command[0] == "--":
        command = command[1:]
    if not command:
        raise ValueError("a command is required after --")

    build_host()
    with tempfile.TemporaryDirectory(prefix=f"flektor-sdk-{language}-") as directory:
        directory_path = Path(directory)
        readiness_path = directory_path / "readiness.json"
        gateway_readiness_path = directory_path / "gateway-readiness.json"
        environment = os.environ.copy()
        environment.update(
            {
                "FLEKTOR_CONFORMANCE_LANGUAGE": language,
                "FLEKTOR_CONFORMANCE_FIXTURE": str(
                    ROOT / "contracts/1.0.0/fixtures/sdk-playground.json"
                ),
            }
        )
        host = subprocess.Popen(
            [
                str(HOST_BIN),
                "--token",
                TOKEN,
                "--readiness",
                str(readiness_path),
            ],
            cwd=ROOT,
            env=environment,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        gateway = None
        try:
            readiness = wait_for_readiness(readiness_path, host)
            if readiness.get("token") != TOKEN:
                raise RuntimeError("conformance host returned an unexpected token")
            gateway = subprocess.Popen(
                [
                    str(GATEWAY_BIN),
                    "--grpc-endpoint",
                    readiness["endpoint"],
                    "--readiness",
                    str(gateway_readiness_path),
                ],
                cwd=ROOT,
                env=environment,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            gateway_readiness = wait_for_readiness(gateway_readiness_path, gateway)
            environment.update(
                {
                    "FLEKTOR_CONFORMANCE_ENDPOINT": gateway_readiness["endpoint"],
                    "FLEKTOR_CONFORMANCE_HTTP_ENDPOINT": gateway_readiness["endpoint"],
                    "FLEKTOR_CONFORMANCE_GRPC_ENDPOINT": readiness["endpoint"],
                    "FLEKTOR_CONFORMANCE_TOKEN": TOKEN,
                }
            )
            completed = subprocess.run(command, cwd=ROOT, env=environment)
            return completed.returncode
        finally:
            if gateway is not None:
                stop_host(gateway)
            stop_host(host)
            if gateway is not None and gateway.returncode not in (0, -signal.SIGINT):
                stderr = (
                    gateway.stderr.read().decode("utf-8", errors="replace")
                    if gateway.stderr
                    else ""
                )
                if stderr.strip():
                    print(stderr.strip(), file=sys.stderr)
            if host.returncode not in (0, -signal.SIGINT):
                stderr = host.stderr.read().decode("utf-8", errors="replace") if host.stderr else ""
                if stderr.strip():
                    print(stderr.strip(), file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run one SDK playground command against an authenticated local engine"
    )
    parser.add_argument("--language", required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    try:
        return run(args.language, args.command)
    except (OSError, RuntimeError, ValueError) as error:
        print(f"sdk playground: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
