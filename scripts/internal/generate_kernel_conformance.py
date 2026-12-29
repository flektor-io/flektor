#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "contracts/1.0.0/fixtures/kernel/kernel-v1.json"
TIME = "2026-12-05T00:00:00.000Z"
LOOKUP = "APP.CONFORMANCE:LOOKUP"
LEFT = "APP.CONFORMANCE:LEFT"
RIGHT = "APP.CONFORMANCE:RIGHT"
ASSERT_CODE = "FLEKTOR.ASSERT.CONFORMANCE_FAILED"


def document(
    identifier: str,
    entry: list[str],
    response_node: str,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]] | None = None,
    completion_policy: str | None = None,
) -> dict[str, Any]:
    workflow: dict[str, Any] = {
        "id": identifier,
        "entry": entry,
        "response_node": response_node,
    }
    if completion_policy is not None:
        workflow["completion_policy"] = completion_policy
    result: dict[str, Any] = {
        "api_version": "1.0.0",
        "workflow": workflow,
        "nodes": nodes,
    }
    if edges:
        result["edges"] = edges
    return result


def expected(
    status: str,
    output: Any,
    node_statuses: dict[str, str],
    calls: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "output": output,
        "nodeStatuses": node_statuses,
        "calls": calls or [],
    }


def call(node_id: str, operation: str, input_value: dict[str, Any]) -> dict[str, Any]:
    return {
        "nodeId": node_id,
        "operation": operation,
        "input": input_value,
        "attempt": 1,
    }


def success(value: dict[str, Any]) -> dict[str, Any]:
    return {"status": "success", "value": value}


def failure(code: str, retryable: bool = False) -> dict[str, Any]:
    return {"status": "failure", "code": code, "retryable": retryable}


def completion(node_id: str, result: dict[str, Any]) -> dict[str, Any]:
    return {
        "nodeId": node_id,
        "result": result,
        "at": TIME,
    }


def shared_cases() -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = []

    values: list[Any] = [
        0,
        1,
        -1,
        2.5,
        "",
        "kernel",
        False,
        True,
        [],
        {"nested": "value"},
    ]
    for index, value in enumerate(values, 1):
        identifier = f"mapping-{index:02d}"
        output = {"value": value, "ordinal": index}
        cases.append(
            {
                "id": identifier,
                "category": "mapping",
                "hostComparable": True,
                "document": document(
                    identifier,
                    ["map"],
                    "map",
                    [
                        {
                            "id": "map",
                            "operation": "mapping",
                            "input": {
                                "value": "@event.value",
                                "ordinal": index,
                            },
                        }
                    ],
                ),
                "input": {"value": value},
                "waves": [],
                "expected": expected("succeeded", output, {"map": "succeeded"}),
            }
        )

    end_values = [
        {},
        42,
        "done",
        False,
        [1, 2, 3],
        {"a": {"b": "c"}},
        None,
        -100,
        19.75,
        "mañana",
    ]
    for index, value in enumerate(end_values, 1):
        identifier = f"end-{index:02d}"
        cases.append(
            {
                "id": identifier,
                "category": "end",
                "hostComparable": True,
                "document": document(
                    identifier,
                    ["finish"],
                    "finish",
                    [
                        {
                            "id": "finish",
                            "operation": "end",
                            "input": {"result": "@event.result"},
                        }
                    ],
                ),
                "input": {"result": value},
                "waves": [],
                "expected": expected(
                    "succeeded", {"result": value}, {"finish": "succeeded"}
                ),
            }
        )

    for index in range(1, 11):
        identifier = f"set-{index:02d}"
        input_value = {"value": index * 3, "label": f"item-{index}"}
        output = {"value": input_value["value"], "label": input_value["label"]}
        cases.append(
            {
                "id": identifier,
                "category": "set",
                "hostComparable": True,
                "document": document(
                    identifier,
                    ["assign"],
                    "finish",
                    [
                        {
                            "id": "assign",
                            "operation": "set",
                            "input": {
                                "set": {
                                    "value": "@event.value",
                                    "label": "@event.label",
                                },
                                "unset": [],
                            },
                        },
                        {
                            "id": "finish",
                            "operation": "end",
                            "input": {
                                "value": "@variables.value",
                                "label": "@variables.label",
                            },
                        },
                    ],
                    [{"from": "assign", "to": "finish"}],
                ),
                "input": input_value,
                "waves": [],
                "expected": expected(
                    "succeeded",
                    output,
                    {"assign": "succeeded", "finish": "succeeded"},
                ),
            }
        )

    for index in range(1, 11):
        identifier = f"assert-{index:02d}"
        value = index * 7
        cases.append(
            {
                "id": identifier,
                "category": "assert",
                "hostComparable": True,
                "document": document(
                    identifier,
                    ["check"],
                    "finish",
                    [
                        {
                            "id": "check",
                            "operation": "assert",
                            "input": {
                                "condition": {"$eq": [value, value]},
                                "code": ASSERT_CODE,
                            },
                        },
                        {
                            "id": "finish",
                            "operation": "end",
                            "input": {"passed": True, "value": "@event.value"},
                        },
                    ],
                    [{"from": "check", "to": "finish"}],
                ),
                "input": {"value": value},
                "waves": [],
                "expected": expected(
                    "succeeded",
                    {"passed": True, "value": value},
                    {"check": "succeeded", "finish": "succeeded"},
                ),
            }
        )

    for index in range(1, 11):
        identifier = f"condition-{index:02d}"
        threshold = index * 10
        score = threshold if index % 2 == 0 else threshold - 1
        accepted = score >= threshold
        selected = "accept" if accepted else "fallback"
        other = "fallback" if accepted else "accept"
        condition = {"$gte": ["@event.score", threshold]}
        inverse = {"$lt": ["@event.score", threshold]}
        cases.append(
            {
                "id": identifier,
                "category": "condition",
                "hostComparable": True,
                "document": document(
                    identifier,
                    ["choice"],
                    selected,
                    [
                        {
                            "id": "choice",
                            "operation": "match",
                            "input": {
                                "cases": [
                                    {
                                        "id": "accepted",
                                        "branch": "accept",
                                        "when": condition,
                                    }
                                ],
                                "default": {"id": "otherwise", "branch": "fallback"},
                            },
                        },
                        {
                            "id": "accept",
                            "operation": "mapping",
                            "input": {"route": "accepted", "threshold": threshold},
                        },
                        {
                            "id": "fallback",
                            "operation": "mapping",
                            "input": {"route": "fallback", "threshold": threshold},
                        },
                    ],
                    [
                        {
                            "from": {"node": "choice", "on": "succeeded", "when": condition},
                            "to": "accept",
                        },
                        {
                            "from": {"node": "choice", "on": "succeeded", "when": inverse},
                            "to": "fallback",
                        },
                    ],
                ),
                "input": {"score": score},
                "waves": [],
                "expected": expected(
                    "succeeded",
                    {"route": "accepted" if accepted else "fallback", "threshold": threshold},
                    {
                        "choice": "succeeded",
                        selected: "succeeded",
                        other: "skipped",
                    },
                ),
            }
        )

    for index in range(1, 11):
        identifier = f"operation-{index:02d}"
        key = f"customer-{index:02d}"
        call_input = {"key": key}
        call_output = {"value": f"record-{index:02d}"}
        cases.append(
            {
                "id": identifier,
                "category": "operation-success",
                "hostComparable": True,
                "operationCatalog": [LOOKUP],
                "document": document(
                    identifier,
                    ["lookup"],
                    "lookup",
                    [
                        {
                            "id": "lookup",
                            "operation": LOOKUP,
                            "input": {"key": "@event.key"},
                        }
                    ],
                ),
                "input": {"key": key},
                "waves": [
                    {
                        "calls": [call("lookup", LOOKUP, call_input)],
                        "completions": [completion("lookup", success(call_output))],
                    }
                ],
                "expected": expected(
                    "succeeded", call_output, {"lookup": "succeeded"}, [call("lookup", LOOKUP, call_input)]
                ),
            }
        )

    for index in range(1, 6):
        identifier = f"operation-failure-{index:02d}"
        key = f"missing-{index:02d}"
        call_input = {"key": key}
        call_spec = call("lookup", LOOKUP, call_input)
        cases.append(
            {
                "id": identifier,
                "category": "failure-edge",
                "hostComparable": True,
                "operationCatalog": [LOOKUP],
                "document": document(
                    identifier,
                    ["lookup"],
                    "fallback",
                    [
                        {
                            "id": "lookup",
                            "operation": LOOKUP,
                            "input": {"key": "@event.key"},
                            "policies": {"on_failure": "continue"},
                        },
                        {
                            "id": "fallback",
                            "operation": "end",
                            "input": {"handled": True, "key": "@event.key"},
                        },
                    ],
                    [{"from": "lookup", "to": "fallback", "on": "failed"}],
                ),
                "input": {"key": key},
                "waves": [
                    {
                        "calls": [call_spec],
                        "completions": [
                            completion(
                                "lookup",
                                failure("APP.CONFORMANCE.UNAVAILABLE", index % 2 == 0),
                            )
                        ],
                    }
                ],
                "expected": expected(
                    "succeeded",
                    {"handled": True, "key": key},
                    {"lookup": "failed", "fallback": "succeeded"},
                    [call_spec],
                ),
            }
        )

    for index in range(1, 6):
        identifier = f"parallel-{index:02d}"
        left_input = {"value": f"left-{index:02d}"}
        right_input = {"value": f"right-{index:02d}"}
        left_output = {"value": f"left-result-{index:02d}"}
        right_output = {"value": f"right-result-{index:02d}"}
        order = ["left", "right"] if index % 2 else ["right", "left"]
        calls_by_node = {
            "left": call("left", LEFT, left_input),
            "right": call("right", RIGHT, right_input),
        }
        results_by_node = {
            "left": success(left_output),
            "right": success(right_output),
        }
        calls = [calls_by_node[node_id] for node_id in order]
        completions = [
            completion(node_id, results_by_node[node_id])
            for node_id in order
        ]
        parallel_nodes = {
            "left": {"id": "left", "operation": LEFT, "input": {"value": "@event.left"}},
            "right": {"id": "right", "operation": RIGHT, "input": {"value": "@event.right"}},
        }
        cases.append(
            {
                "id": identifier,
                "category": "parallel-all-completed",
                "hostComparable": True,
                "operationCatalog": [LEFT, RIGHT],
                "document": document(
                    identifier,
                    order,
                    "finish",
                    [
                        parallel_nodes[node_id] for node_id in order
                    ] + [
                        {
                            "id": "finish",
                            "operation": "end",
                            "input": {
                                "left": "@node.left.output.value",
                                "right": "@node.right.output.value",
                            },
                        },
                    ],
                    [{"from": "left", "to": "finish"}, {"from": "right", "to": "finish"}],
                    "all_completed",
                ),
                "input": {"left": left_input["value"], "right": right_input["value"]},
                "waves": [{"calls": calls, "completions": completions}],
                "expected": expected(
                    "succeeded",
                    {"left": left_output["value"], "right": right_output["value"]},
                    {"left": "succeeded", "right": "succeeded", "finish": "succeeded"},
                    calls,
                ),
            }
        )

    for order in (["write-left", "write-right"], ["write-right", "write-left"]):
        identifier = f"parallel-variable-order-{order[0].removeprefix('write-')}"
        last_writer = order[-1].removeprefix("write-")
        nodes_by_id = {
            "write-left": {
                "id": "write-left",
                "operation": "set",
                "input": {"set": {"winner": "left"}, "unset": []},
            },
            "write-right": {
                "id": "write-right",
                "operation": "set",
                "input": {"set": {"winner": "right"}, "unset": []},
            },
        }
        cases.append(
            {
                "id": identifier,
                "category": "parallel-variable-order",
                "hostComparable": True,
                "document": document(
                    identifier,
                    order,
                    "finish",
                    [
                        nodes_by_id[node_id] for node_id in order
                    ]
                    + [
                        {
                            "id": "finish",
                            "operation": "end",
                            "input": {"winner": "@variables.winner"},
                        }
                    ],
                    [
                        {"from": node_id, "to": "finish"}
                        for node_id in ("write-left", "write-right")
                    ],
                    "all_completed",
                ),
                "input": {},
                "waves": [],
                "expected": expected(
                    "succeeded",
                    {"winner": last_writer},
                    {
                        "write-left": "succeeded",
                        "write-right": "succeeded",
                        "finish": "succeeded",
                    },
                ),
            }
        )

    identifier = "application-function-01"
    function_document = document(
        identifier,
        ["map"],
        "map",
        [
            {
                "id": "map",
                "operation": "mapping",
                "input": {
                    "value": {
                        "$call": {
                            "fn": "app.double",
                            "args": ["@event.value"],
                        }
                    }
                },
            }
        ],
    )
    function_document["functions"] = [
        {"name": "app.double", "version": "1", "args": 1}
    ]
    function_expected = expected(
        "succeeded", {"value": 42}, {"map": "succeeded"}
    )
    function_expected["functionCalls"] = {"app.double": 1}
    cases.append(
        {
            "id": identifier,
            "category": "application-function",
            "hostComparable": True,
            "document": function_document,
            "input": {"value": 21},
            "waves": [],
            "expected": function_expected,
        }
    )

    if len(cases) != 73:
        raise RuntimeError(f"expected 73 shared conformance cases, found {len(cases)}")
    return cases


def kernel_only_cases() -> list[dict[str, Any]]:
    cases: list[dict[str, Any]] = []
    unsupported = document(
        "rejects-retry-policy",
        ["finish"],
        "finish",
        [{"id": "finish", "operation": "end", "input": {"ok": True}}],
    )
    unsupported["workflow"]["retry_profiles"] = {
        "default": {"max_attempts": 2, "backoff_ms": 0}
    }
    cases.append(
        {
            "id": "rejects-retry-policy",
            "action": "compile",
            "document": unsupported,
            "expectedError": "FLEKTOR.KERNEL.UNSUPPORTED_FEATURE",
        }
    )
    input_schema = document(
        "rejects-invalid-event",
        ["finish"],
        "finish",
        [{"id": "finish", "operation": "end", "input": {"ok": True}}],
    )
    input_schema["workflow"]["input_schema"] = {
        "type": "object",
        "required": ["value"],
        "properties": {"value": {"type": "number"}},
        "additionalProperties": False,
    }
    cases.append(
        {
            "id": "rejects-invalid-event",
            "action": "invalid-input",
            "document": input_schema,
            "input": {},
            "expectedError": "FLEKTOR.KERNEL.INVALID_INPUT",
        }
    )
    cases.append(
        {
            "id": "rejects-input-byte-limit",
            "action": "input-limit",
            "document": document(
                "rejects-input-byte-limit",
                ["finish"],
                "finish",
                [{"id": "finish", "operation": "end", "input": {"ok": True}}],
            ),
            "input": {"value": "larger-than-the-configured-limit"},
            "limit": 4,
            "expectedError": "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
        }
    )
    cases.append(
        {
            "id": "rejects-output-byte-limit",
            "action": "output-limit",
            "document": document(
                "rejects-output-byte-limit",
                ["map"],
                "map",
                [{"id": "map", "operation": "mapping", "input": {"value": "@event.value"}}],
            ),
            "input": {"value": "larger-than-the-configured-limit"},
            "limit": 4,
            "expectedError": "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
        }
    )
    cases.append(
        {
            "id": "rejects-parallel-pending-limit",
            "action": "pending-limit",
            "document": document(
                "rejects-parallel-pending-limit",
                ["left", "right"],
                "finish",
                [
                    {"id": "left", "operation": LEFT, "input": {"value": 1}},
                    {"id": "right", "operation": RIGHT, "input": {"value": 2}},
                    {"id": "finish", "operation": "end", "input": {"ok": True}},
                ],
                [{"from": "left", "to": "finish"}, {"from": "right", "to": "finish"}],
                "all_completed",
            ),
            "operationCatalog": [LEFT, RIGHT],
            "input": {},
            "limit": 1,
            "expectedError": "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
        }
    )
    cases.append(
        {
            "id": "rejects-step-limit",
            "action": "step-limit",
            "document": document(
                "rejects-step-limit",
                ["first"],
                "finish",
                [
                    {"id": "first", "operation": "mapping", "input": {"ok": True}},
                    {"id": "finish", "operation": "end", "input": {"ok": True}},
                ],
                [{"from": "first", "to": "finish"}],
            ),
            "input": {},
            "limit": 1,
            "expectedError": "FLEKTOR.KERNEL.LIMIT_EXCEEDED",
        }
    )
    return cases


def main() -> None:
    fixture = {
        "schemaVersion": 1,
        "profile": "kernel.v1",
        "description": "Shared deterministic conformance cases for the Flektor kernel and TestSession.",
        "initialTime": TIME,
        "sharedCases": shared_cases(),
        "kernelOnlyCases": kernel_only_cases(),
        "portabilityExceptions": [],
    }
    rendered = json.dumps(fixture, indent=2, ensure_ascii=False) + "\n"
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    arguments = parser.parse_args()
    if arguments.check:
        if not OUTPUT.is_file() or OUTPUT.read_text(encoding="utf-8") != rendered:
            raise SystemExit("Kernel conformance fixture is stale; regenerate the contracts scope.")
        return
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(rendered, encoding="utf-8")


if __name__ == "__main__":
    main()
