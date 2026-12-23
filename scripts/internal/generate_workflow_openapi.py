#!/usr/bin/env python3
"""Generate the OpenAPI document of the HTTP/JSON mapping of flektor.api.v1.WorkflowService.

The protobuf file is the only source. It uses a small part of the language: unary methods, messages
with scalar or message fields, and line comments. Anything else stops the generation.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "contracts/1.0.0/proto/flektor_workflow_api_v1.proto"
OUTPUT = ROOT / "contracts/1.0.0/openapi/flektor_workflow_api_v1.json"

RPC = re.compile(r"rpc (\w+)\((\w+)\) returns \((\w+)\);")
FIELD = re.compile(r"(repeated |optional )?(\w+) (\w+) = \d+;")
SCALARS: dict[str, dict[str, Any]] = {
    "string": {"type": "string"},
    "bool": {"type": "boolean"},
    "uint32": {"type": "integer", "format": "int64", "minimum": 0, "maximum": 4294967295},
}
ERROR_STATUSES = {
    "400": "The request is not valid.",
    "401": "The bearer token is missing or not valid.",
    "403": "The token does not grant this operation in the scope.",
    "404": "The workflow, the execution, or its result does not exist in the scope.",
    "409": "The request conflicts with the state of the Host. The envelope code names the case.",
    "429": "The Host cannot accept more work now.",
    "501": "The Host does not serve this API.",
    "503": "The Host cannot answer now, or another Host owns the result.",
    "504": "The deadline of the call passed.",
}


class GenerationError(ValueError):
    pass


def camel(name: str) -> str:
    head, *tail = name.split("_")
    return head + "".join(part.title() for part in tail)


class Proto:
    """The service and the messages of the source file, each with its comment."""

    def __init__(self, text: str) -> None:
        self.package = ""
        self.service = ("", "")
        self.methods: list[tuple[str, str, str, str]] = []
        self.messages: dict[str, tuple[str, list[tuple[str, str, str, str]]]] = {}
        self._parse(text)

    def _parse(self, text: str) -> None:
        comment: list[str] = []
        block = ""
        for number, raw in enumerate(text.splitlines(), 1):
            line = raw.strip()
            if line.startswith("//"):
                comment.append(line.removeprefix("//").strip())
                continue
            description = self._paragraphs(comment)
            comment = []
            if not line or line == 'syntax = "proto3";':
                continue
            if line == "}":
                block = ""
            elif line.startswith("package "):
                self.package = line.removeprefix("package ").rstrip(";")
            elif line.startswith("service ") and line.endswith("{"):
                block = "service"
                self.service = (line.split()[1], description)
            elif line.startswith("message ") and line.endswith("{"):
                block = line.split()[1]
                self.messages[block] = (description, [])
            elif block == "service" and (match := RPC.fullmatch(line)):
                self.methods.append((match[1], match[2], match[3], description))
            elif block and block != "service" and (match := FIELD.fullmatch(line)):
                label = (match[1] or "").strip()
                self.messages[block][1].append((label, match[2], match[3], description))
            else:
                raise GenerationError(f"line {number} uses an unsupported construct")

    @staticmethod
    def _paragraphs(lines: list[str]) -> str:
        paragraphs = "\n".join(lines).split("\n\n")
        return "\n\n".join(" ".join(paragraph.split("\n")) for paragraph in paragraphs)


class OpenApi:
    def __init__(self, proto: Proto) -> None:
        self.proto = proto
        self.requests = {request for _, request, _, _ in proto.methods}

    def document(self) -> dict[str, Any]:
        service, description = self.proto.service
        full_name = f"{self.proto.package}.{service}"
        return {
            "openapi": "3.1.0",
            "info": {
                "title": full_name,
                "version": self.proto.package.rsplit(".", 1)[-1],
                "description": description,
                "x-generated-by": "scripts/internal/generate_workflow_openapi.py",
            },
            "security": [{"bearer": []}],
            "paths": {
                f"/{full_name}/{name}": {"post": self._operation(name, request, response, text)}
                for name, request, response, text in self.proto.methods
            },
            "components": {
                "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
                "responses": {status: self._error(text) for status, text in ERROR_STATUSES.items()},
                "schemas": {name: self._schema(name) for name in self.proto.messages}
                | {"Error": self._error_schema()},
            },
        }

    @staticmethod
    def _operation(name: str, request: str, response: str, description: str) -> dict[str, Any]:
        def body(message: str) -> dict[str, Any]:
            return {"application/json": {"schema": {"$ref": f"#/components/schemas/{message}"}}}

        return {
            "operationId": name[0].lower() + name[1:],
            "description": description,
            "requestBody": {"required": True, "content": body(request)},
            "responses": {"200": {"description": "The operation succeeded.", "content": body(response)}}
            | {status: {"$ref": f"#/components/responses/{status}"} for status in ERROR_STATUSES},
        }

    def _schema(self, name: str) -> dict[str, Any]:
        description, fields = self.proto.messages[name]
        schema: dict[str, Any] = {"type": "object"}
        if description:
            schema["description"] = description
        schema["properties"] = {
            camel(field): self._property(label, kind, text, name in self.requests)
            for label, kind, field, text in fields
        }
        if name in self.requests:
            schema["additionalProperties"] = False
        return schema

    def _property(self, label: str, kind: str, description: str, request: bool) -> dict[str, Any]:
        if kind == "uint64":
            # The protobuf JSON mapping writes a 64-bit integer as a string and reads both forms.
            text = {"type": "string", "format": "uint64", "pattern": "^[0-9]+$"}
            value = {"oneOf": [text, {"type": "integer", "minimum": 0}]} if request else text
        elif kind in SCALARS:
            value = dict(SCALARS[kind])
        elif kind in self.proto.messages:
            value = {"$ref": f"#/components/schemas/{kind}"}
        else:
            raise GenerationError(f"type {kind} has no JSON mapping here")
        if label == "repeated":
            value = {"type": "array", "items": value}
        return value | ({"description": description} if description else {})

    @staticmethod
    def _error(description: str) -> dict[str, Any]:
        return {
            "description": description,
            "headers": {
                "flektor-error-bin": {
                    "description": "The structured error envelope, as base64 of its JSON text.",
                    "schema": {"type": "string", "contentEncoding": "base64"},
                }
            },
            "content": {
                "application/connect+json": {"schema": {"$ref": "#/components/schemas/Error"}}
            },
        }

    @staticmethod
    def _error_schema() -> dict[str, Any]:
        return {
            "type": "object",
            "description": "The transport class. Use the envelope in the header to identify the case.",
            "required": ["code", "message"],
            "properties": {"code": {"type": "string"}, "message": {"type": "string"}},
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    arguments = parser.parse_args()
    try:
        document = OpenApi(Proto(SOURCE.read_text(encoding="utf-8"))).document()
    except (OSError, GenerationError) as error:
        print(f"workflow OpenAPI generation failed: {error}", file=sys.stderr)
        return 1
    content = json.dumps(document, indent=2, ensure_ascii=False) + "\n"
    if arguments.write:
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT.write_text(content, encoding="utf-8", newline="\n")
        return 0
    if not OUTPUT.is_file() or OUTPUT.read_text(encoding="utf-8") != content:
        print(
            f"{OUTPUT.relative_to(ROOT).as_posix()} is stale. Repair with: "
            "./scripts/sync_generated.sh --write --only contracts",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
