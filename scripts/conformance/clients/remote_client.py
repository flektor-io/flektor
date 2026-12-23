#!/usr/bin/env python3
"""Private pilot of a remote client without a Flektor SDK, for RFC SDK-15.

It uses only the Python standard library and the Connect JSON gateway. ControlService is not a public
contract, so this file is a conformance probe and not a supported client. The server must already run on
the loopback address. The token comes from FLEKTOR_TOKEN.
"""

from __future__ import annotations

import argparse
import base64
import http.client
import json
import os
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[3]
CONTROL = "/flektor.control.v1.ControlService"
ENGINE = "/flektor.engine.v1.EngineService"


class RemoteError(Exception):
    """A failure with the stable code that the server reported."""

    def __init__(self, code: str, status: int | None) -> None:
        super().__init__(code)
        self.code = code
        self.status = status


def encoded(value: Any) -> str:
    return base64.b64encode(json.dumps(value).encode()).decode()


class RemoteClient:
    def __init__(self, endpoint: str, token: str, scope: dict[str, str], timeout: float = 10) -> None:
        self.address = urlsplit(endpoint).netloc
        self.token = token
        self.scope = scope
        self.timeout = timeout

    def call(self, path: str, body: dict[str, Any], *, drop_response: bool = False) -> dict[str, Any]:
        connection = http.client.HTTPConnection(self.address, timeout=self.timeout)
        try:
            headers = {"authorization": f"Bearer {self.token}", "content-type": "application/json"}
            connection.request("POST", path, json.dumps(body), headers)
            if drop_response:
                return {}
            response = connection.getresponse()
            value = json.loads(response.read())
            if response.status != 200:
                raise RemoteError(self.error_code(response, value), response.status)
            return value
        except (OSError, http.client.HTTPException) as error:
            raise RemoteError("TRANSPORT_UNAVAILABLE", None) from error
        finally:
            connection.close()

    @staticmethod
    def error_code(response: http.client.HTTPResponse, value: dict[str, Any]) -> str:
        envelope = response.getheader("flektor-error-bin")
        if envelope is None:
            return value["code"]
        return json.loads(base64.b64decode(envelope + "=" * (-len(envelope) % 4)))["code"]

    def negotiate(self, contract_digest: str | None = None) -> dict[str, Any]:
        request: dict[str, Any] = {"clientMinVersion": 1, "clientMaxVersion": 1, "handshake": True}
        if contract_digest is not None:
            request["contractDigest"] = contract_digest
        return self.call(f"{ENGINE}/Negotiate", request)

    def register(self, workflow: dict, key: str) -> dict[str, Any]:
        request = {
            "scope": self.scope,
            "requestId": str(uuid.uuid4()),
            "idempotencyKey": key,
            "workflowId": workflow["workflow"]["id"],
            "workflowVersion": workflow["workflow"].get("version", "1.0.0"),
            "documentJson": encoded(workflow),
        }
        return self.call(f"{CONTROL}/RegisterGraphWorkflow", request)

    def start(
        self, workflow: dict, event: Any, key: str, *, collect: bool = False, drop_response: bool = False
    ) -> dict[str, Any]:
        request = {
            "scope": self.scope,
            "requestId": str(uuid.uuid4()),
            "registeredWorkflowId": workflow["workflow"]["id"],
            "registeredWorkflowVersion": workflow["workflow"].get("version", "1.0.0"),
            "inputJson": encoded(event),
            "idempotencyKey": key,
            "executionId": self.execution_id(key),
            "collectResult": collect,
        }
        return self.call(f"{CONTROL}/StartExecution", request, drop_response=drop_response).get("execution", {})

    @staticmethod
    def execution_id(key: str) -> str:
        """Derive the ID from the key, so that a retry sends the same request."""
        return str(uuid.uuid5(uuid.NAMESPACE_OID, key))

    def take_result(self, execution_id: str) -> Any:
        request = {"scope": self.scope, "execution": {"executionId": execution_id, "runId": "run-0"}}
        response = self.call(f"{CONTROL}/TakeExecutionResult", request)
        if response.get("errorMessage"):
            raise RemoteError("EXECUTION_FAILED", None)
        return json.loads(base64.b64decode(response["resultJson"]))

    def run(self, workflow: dict, event: Any, key: str) -> Any:
        """Wait for the result on a second connection, then start.

        The server holds a start that collects its result until that wait is registered.
        """
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(self.take_result, self.execution_id(key))
            self.start(workflow, event, key, collect=True)
            return result.result()


def observe(client: RemoteClient, scenario: dict[str, Any], workflow: dict, run: str) -> dict[str, Any]:
    key = f"{run}-{scenario.get('key', scenario['id'])}"
    try:
        if scenario["call"] == "negotiate":
            return client.negotiate(scenario.get("contractDigest"))
        if scenario["call"] == "raw":
            return client.call(scenario["method"], scenario["body"])
        if scenario["call"] == "run":
            return {"output": client.run(workflow, scenario["input"], key)}
        dropped = scenario.get("dropFirstResponse", False)
        first = client.start(workflow, scenario["input"], key, drop_response=dropped)
        second = client.start(workflow, scenario.get("secondInput", scenario["input"]), key)
        third = client.start(workflow, scenario.get("secondInput", scenario["input"]), key)
        return {"sameExecution": second == third and (dropped or first == second)}
    except RemoteError as error:
        return {"error": error.code}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", default="http://127.0.0.1:3000")
    parser.add_argument("--organization", default="acme")
    args = parser.parse_args()
    document = json.loads((Path(__file__).parent / "scenarios.json").read_text(encoding="utf-8"))
    workflow = json.loads((ROOT / document["workflow"]).read_text(encoding="utf-8"))
    scope = {"organization": args.organization, "project": "orders", "environment": "test"}
    run = uuid.uuid4().hex
    try:
        RemoteClient(args.endpoint, os.environ["FLEKTOR_TOKEN"], scope).register(workflow, f"register-{run}")
    except RemoteError as error:
        print(f"the workflow registration failed: {error.code}", file=sys.stderr)
        return 1
    failed = 0
    for scenario in document["scenarios"]:
        target = scope | {"organization": scenario.get("organization", args.organization)}
        client = RemoteClient(args.endpoint, scenario.get("token", os.environ["FLEKTOR_TOKEN"]), target)
        actual = observe(client, scenario, workflow, run)
        passed = all(actual.get(name) == value for name, value in scenario["expect"].items())
        failed += not passed
        detail = "" if passed else f": expected {scenario['expect']}, received {actual}"
        print(f"{'ok  ' if passed else 'FAIL'} {scenario['id']}{detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
