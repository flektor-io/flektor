#!/usr/bin/env python3
"""Independent wire client of flektor.api.v1.WorkflowService, with the Python standard library only.

It starts a disposable flektor-server on the loopback address, registers the workflows of the shared
fixture, and runs the scenarios over HTTP/JSON. With --also, it then runs another client against the
same server. That client reads the endpoint and the token from FLEKTOR_ENDPOINT and FLEKTOR_TOKEN.
"""

from __future__ import annotations

import argparse
import base64
import http.client
import json
import os
import secrets
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from remote_client import RemoteClient

ROOT = Path(__file__).resolve().parents[3]
FIXTURE = ROOT / "contracts/1.0.0/fixtures/workflow-api-conformance.json"
SCOPE = {"organization": "acme", "project": "orders", "environment": "test"}
BUSY_RETRIES = 100
BUSY_DELAY_SECONDS = 0.02


class CallError(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(f"HTTP {status} {code}")
        self.status = status
        self.code = code


class Mismatch(Exception):
    """The server did not give the expected answer."""


class WorkflowClient:
    def __init__(self, endpoint: str, token: str) -> None:
        self.address = urlsplit(endpoint).netloc
        self.token = token

    def call(
        self, method: str, request: dict[str, Any], token: str | None = None, timeout: float = 60
    ) -> dict[str, Any]:
        connection = http.client.HTTPConnection(self.address, timeout=timeout)
        try:
            headers = {
                "authorization": f"Bearer {token or self.token}",
                "content-type": "application/json",
            }
            path = f"/flektor.api.v1.WorkflowService/{method}"
            connection.request("POST", path, json.dumps(request), headers)
            response = connection.getresponse()
            body = response.read()
            if response.status == 200:
                return json.loads(body)
            envelope = response.getheader("flektor-error-bin")
            if envelope is None:
                raise Mismatch(f"HTTP {response.status} has no error envelope")
            raise CallError(response.status, json.loads(base64.b64decode(envelope))["code"])
        finally:
            connection.close()


class Runner:
    def __init__(self, fixture: dict[str, Any], client: WorkflowClient) -> None:
        self.fixture = fixture
        self.client = client
        self.run_id = uuid.uuid4().hex
        self.saved: dict[str, Any] = {}
        limits = client.call("Negotiate", {"clientMinVersion": 1, "clientMaxVersion": 1})
        self.retention = int(limits["resultRetentionMs"]) / 1000

    def request(self, step: dict[str, Any]) -> dict[str, Any]:
        request: dict[str, Any] = {}
        if step["call"] != "Negotiate":
            request["scope"] = SCOPE | step.get("scope", {})
        if "workflow" in step:
            request["workflowId"] = self.fixture["workflows"][step["workflow"]]["workflow"]["id"]
            request["workflowVersion"] = "1.0.0"
        if "input" in step:
            request["inputJson"] = json.dumps(step["input"])
        if "key" in step:
            request["idempotencyKey"] = f"{self.run_id}-{step['key']}"
        if "execution" in step:
            request["execution"] = self.saved[step["execution"]]
        return request | step.get("request", {})

    def step(self, step: dict[str, Any]) -> None:
        request = self.request(step)
        if step.get("waitPastRetention"):
            self.wait_past_retention(request)
        if "cancelAfterMs" in step:
            try:
                self.client.call(step["call"], request, timeout=step["cancelAfterMs"] / 1000)
            except TimeoutError:
                return
            raise Mismatch("the call ended before it was cancelled")
        for attempt in range(BUSY_RETRIES):
            try:
                response = self.client.call(step["call"], request, step.get("token"))
                break
            except CallError as error:
                busy = step.get("retryBusy") and error.code == "EXECUTION_CONFLICT"
                if busy and attempt + 1 < BUSY_RETRIES:
                    time.sleep(BUSY_DELAY_SECONDS)
                    continue
                expected = step.get("error", {})
                if (error.code, error.status) != (expected.get("code"), expected.get("http")):
                    raise Mismatch(f"received {error}") from error
                return
        if step.get("dropResponse"):
            return
        if "error" in step:
            raise Mismatch(f"expected {step['error']}, received {response}")
        self.accept(step, response)

    def accept(self, step: dict[str, Any], response: dict[str, Any]) -> None:
        for field, expected in step.get("expect", {}).items():
            if field == "output":
                actual = json.loads(response["outputJson"])
            elif field == "errorCode":
                actual = json.loads(response["errorJson"])["code"]
            else:
                actual = response.get(field)
                if isinstance(actual, str) and type(expected) is int:
                    actual = int(actual)
            if actual != expected:
                raise Mismatch(f"{field}: expected {expected}, received {actual}")
        if "same" in step and response["execution"] != self.saved[step["same"]]:
            raise Mismatch("the retry returned another execution")
        if "save" in step:
            self.saved[step["save"]] = response["execution"]

    def wait_past_retention(self, request: dict[str, Any]) -> None:
        status = {"scope": request["scope"], "execution": request["execution"]}
        for _ in range(BUSY_RETRIES):
            if self.client.call("GetWorkflowStatus", status)["terminal"]:
                break
            time.sleep(BUSY_DELAY_SECONDS)
        time.sleep(self.retention + 0.5)

    def run(self) -> int:
        failed = 0
        for scenario in self.fixture["scenarios"]:
            try:
                for index, step in enumerate(scenario["steps"]):
                    try:
                        self.step(step)
                    except (CallError, OSError, http.client.HTTPException, KeyError) as error:
                        raise Mismatch(f"step {index}: {error!r}") from error
                    except Mismatch as error:
                        raise Mismatch(f"step {index}: {error}") from error
                print(f"ok   {scenario['id']}")
            except Mismatch as error:
                failed += 1
                print(f"FAIL {scenario['id']}: {error}")
        print(f"{len(self.fixture['scenarios']) - failed} scenarios passed, {failed} failed")
        return failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True, help="the flektor-server executable")
    parser.add_argument("--also", nargs=argparse.REMAINDER, help="another client to run afterwards")
    arguments = parser.parse_args()
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    token = secrets.token_hex(48)
    options = ["--workflow-api", "--organization", SCOPE["organization"]]
    listeners = ["--grpc-bind", "127.0.0.1:0", "--http-bind", "127.0.0.1:0"]
    server = subprocess.Popen(
        [arguments.server.resolve(), *options, *listeners],
        env=os.environ | {"FLEKTOR_TOKEN": token},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        startup = server.stderr.readline()
        endpoints = [word.rstrip(";") for word in startup.split() if word.startswith("http://")]
        if len(endpoints) != 2:
            print(f"the server did not start: {startup.strip()}", file=sys.stderr)
            return 1
        for name, workflow in fixture["workflows"].items():
            RemoteClient(endpoints[1], token, SCOPE).register(workflow, f"register-{name}")
        failed = Runner(fixture, WorkflowClient(endpoints[1], token)).run()
        if arguments.also:
            environment = os.environ | {"FLEKTOR_ENDPOINT": endpoints[1], "FLEKTOR_TOKEN": token}
            failed += subprocess.run(arguments.also, env=environment, check=False).returncode != 0
        return 1 if failed else 0
    finally:
        server.terminate()
        server.wait()


if __name__ == "__main__":
    sys.exit(main())
