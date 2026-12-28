#!/usr/bin/env python3
"""Generates the seed corpus of the fuzz targets from the frozen contract fixtures.

Seeds are derived deterministically from ``contracts/1.0.0/fixtures`` where a contract fixture
exists. The decimal formula target uses fixed arithmetic, rounding, and root expressions. The
output only contains fixture placeholder values or these fixed formulas; ``SecretScanner`` rejects
anything shaped like a real credential before a file is written.

Usage:
    python3 fuzz/seed_corpus.py            Rewrite fuzz/corpus/<target>/
    python3 fuzz/seed_corpus.py --check    Fail when the committed corpus differs
"""

import argparse
import base64
import hashlib
import io
import json
import re
import shutil
import struct
import sys
import tarfile
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
FIXTURES = REPOSITORY_ROOT / "contracts" / "1.0.0" / "fixtures"
CORPUS = REPOSITORY_ROOT / "fuzz" / "corpus"
ENTRY_POINTS = REPOSITORY_ROOT / "sdk" / "rust" / "src" / "fuzzing.rs"


class SecretScanner:
    """Rejects seed content that looks like a real credential."""

    PATTERNS = {
        "private key": re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
        "AWS access key": re.compile(rb"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
        "GitHub token": re.compile(rb"\bgh[pousr]_[A-Za-z0-9]{36,}\b"),
        "Slack token": re.compile(rb"\bxox[abprs]-[A-Za-z0-9-]{10,}\b"),
        "JSON Web Token": re.compile(rb"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\."),
    }

    @classmethod
    def assert_clean(cls, name, content):
        for label, pattern in cls.PATTERNS.items():
            if pattern.search(content):
                raise ValueError(f"seed {name} contains something shaped like a {label}")


class ProtoWriter:
    """Minimal protobuf wire encoder for the messages the seeds need."""

    VARINT = 0
    LENGTH_DELIMITED = 2

    def __init__(self):
        self.buffer = bytearray()

    @staticmethod
    def varint(value):
        out = bytearray()
        value &= (1 << 64) - 1
        while True:
            chunk = value & 0x7F
            value >>= 7
            if value:
                out.append(chunk | 0x80)
            else:
                out.append(chunk)
                return bytes(out)

    def _tag(self, field, wire_type):
        self.buffer += self.varint((field << 3) | wire_type)

    def uint(self, field, value):
        if value:
            self._tag(field, self.VARINT)
            self.buffer += self.varint(int(value))
        return self

    def boolean(self, field, value):
        return self.uint(field, 1 if value else 0)

    def optional_boolean(self, field, value):
        self._tag(field, self.VARINT)
        self.buffer += self.varint(1 if value else 0)
        return self

    def raw(self, field, payload):
        if payload:
            self._tag(field, self.LENGTH_DELIMITED)
            self.buffer += self.varint(len(payload)) + payload
        return self

    def string(self, field, value):
        return self.raw(field, (value or "").encode("utf-8"))

    def strings(self, field, values):
        for value in values:
            self.string(field, value)
        return self

    def message(self, field, writer):
        self._tag(field, self.LENGTH_DELIMITED)
        payload = bytes(writer.buffer)
        self.buffer += self.varint(len(payload)) + payload
        return self

    def messages(self, field, writers):
        for writer in writers:
            self.message(field, writer)
        return self

    def bytes(self):
        return bytes(self.buffer)


class FixtureSet:
    """Loads the JSON and YAML fixtures that feed the seeds."""

    @staticmethod
    def json(name):
        return json.loads((FIXTURES / name).read_text(encoding="utf-8"))

    @staticmethod
    def text_files(pattern):
        return sorted(FIXTURES.glob(pattern))

    @staticmethod
    def compact(value):
        return json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8")


class WorkerFrames:
    """Encodes the lifecycle frames of ``worker-protocol.json`` as ``WorkerActivationFrame``."""

    def __init__(self, protocol):
        self.frames = protocol["frames"]

    @staticmethod
    def reference(data):
        return (
            ProtoWriter()
            .string(1, data["activationId"])
            .string(2, data["leaseToken"])
            .uint(3, data["fence"])
        )

    def hello(self):
        data = self.frames["hello"]
        body = (
            ProtoWriter()
            .string(1, data["workerId"])
            .string(2, data["buildId"])
            .strings(3, data["capabilities"])
            .uint(4, data["availableSlots"])
            .strings(5, data["queues"])
            .uint(6, data["protocolMin"])
            .uint(7, data["protocolMax"])
            .boolean(10, data["draining"])
            .string(12, data["workerInstanceId"])
            .string(13, data["sessionId"])
            .messages(14, [self.reference(item) for item in data["reconnectManifest"]])
            .string(15, data["contractDigest"])
        )
        return ProtoWriter().message(1, body).bytes()

    def activation(self):
        data = self.frames["activation"]
        body = (
            ProtoWriter()
            .string(1, data["leaseToken"])
            .raw(2, base64.b64decode(data["task"]))
            .uint(3, data["fence"])
            .string(4, data["activationId"])
            .uint(5, data["deliveryAttempt"])
            .string(6, data["idempotencyKey"])
            .uint(7, data["leaseExpiresAtMs"])
        )
        return ProtoWriter().message(2, body).bytes()

    def completion(self):
        data = self.frames["completion"]
        body = (
            ProtoWriter()
            .string(1, data["leaseToken"])
            .uint(2, data["fence"])
            .raw(3, base64.b64decode(data["result"]))
            .string(5, data["activationId"])
            .string(6, data["sessionId"])
        )
        return ProtoWriter().message(3, body).bytes()

    def receipt(self):
        data = self.frames["receipt"]
        body = (
            ProtoWriter()
            .string(1, data["leaseToken"])
            .boolean(2, data["accepted"])
            .string(4, data["activationId"])
            .string(5, data["sessionId"])
            .uint(6, data["fence"])
        )
        return ProtoWriter().message(4, body).bytes()

    def flow_control(self):
        body = ProtoWriter().uint(1, self.frames["flowControl"]["availableSlots"])
        return ProtoWriter().message(5, body).bytes()

    def heartbeat(self):
        data = self.frames["heartbeat"]
        body = (
            ProtoWriter()
            .string(1, data["workerId"])
            .uint(2, data["availableSlots"])
            .boolean(3, data["draining"])
            .string(4, data["workerInstanceId"])
            .string(5, data["sessionId"])
            .messages(6, [self.reference(item) for item in data["activeLeases"]])
        )
        return ProtoWriter().message(7, body).bytes()

    def goodbye(self):
        data = self.frames["goodbye"]
        body = (
            ProtoWriter()
            .string(1, data["workerId"])
            .string(2, data["reason"])
            .string(3, data["workerInstanceId"])
            .string(4, data["sessionId"])
        )
        return ProtoWriter().message(8, body).bytes()

    def cancel(self):
        data = self.frames["cancel"]
        body = (
            ProtoWriter()
            .string(1, data["leaseToken"])
            .uint(2, data["fence"])
            .string(3, data["reason"])
            .string(4, data["activationId"])
        )
        return ProtoWriter().message(9, body).bytes()

    def seeds(self):
        return {
            "hello": self.hello(),
            "activation": self.activation(),
            "completion": self.completion(),
            "receipt": self.receipt(),
            "flow-control": self.flow_control(),
            "heartbeat": self.heartbeat(),
            "goodbye": self.goodbye(),
            "cancel": self.cancel(),
        }


class EngineRequests:
    """Encodes engine requests prefixed by the selector byte of ``EngineRequestKind``."""

    NEGOTIATE, INVOKE, INVOKE_BATCH, STREAM_COMMAND, ERROR_ENVELOPE = range(5)

    ERROR_FIELDS = (
        ("code", 1), ("phase", 2), ("message", 3), ("node", 6),
        ("contractVersion", 8), ("correlationId", 9), ("scope", 10), ("category", 11),
    )

    def __init__(self, protocol, ingress, errors):
        self.hello = protocol["frames"]["hello"]
        self.ingress = ingress
        self.errors = errors

    @staticmethod
    def selected(kind, writer):
        return bytes([kind]) + writer.bytes()

    def negotiate(self):
        body = (
            ProtoWriter()
            .uint(1, 1)
            .uint(2, 1)
            .strings(3, self.hello["capabilities"])
            .boolean(4, True)
            .string(5, self.hello["contractDigest"])
            .string(6, "1.0.0")
            .string(7, "1.0.0")
        )
        return self.selected(self.NEGOTIATE, body)

    def invoke(self):
        body = (
            ProtoWriter()
            .string(1, "Send")
            .raw(2, FixtureSet.compact(self.ingress["request"]))
            .uint(3, 30000)
            .string(4, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
            .string(5, "vendor=fixture")
            .string(6, "tenant=fixture")
            .string(8, self.ingress["request"]["event"]["eventId"])
        )
        return self.selected(self.INVOKE, body)

    def invoke_batch(self):
        items = [
            ProtoWriter()
            .string(1, f"request-{index}")
            .string(2, operation)
            .raw(3, FixtureSet.compact(self.ingress["request"]))
            for index, operation in enumerate(("Send", "Lookup"), start=1)
        ]
        return self.selected(self.INVOKE_BATCH, ProtoWriter().messages(1, items))

    def stream_commands(self):
        commands = {
            "input": ProtoWriter().message(
                2, ProtoWriter().raw(1, b"fixture payload").string(2, "application/octet-stream")
            ),
            "credit": ProtoWriter().message(3, ProtoWriter().uint(1, 8)),
            "ack": ProtoWriter().message(4, ProtoWriter().uint(1, 1)),
            "cancel": ProtoWriter().message(6, ProtoWriter().string(1, "deadline")),
        }
        return {
            name: self.selected(self.STREAM_COMMAND, writer) for name, writer in commands.items()
        }

    def error_envelopes(self):
        seeds = {}
        for case in self.errors["cases"]:
            envelope = case.get("envelope")
            if not isinstance(envelope, dict):
                continue
            body = ProtoWriter()
            for key, field in self.ERROR_FIELDS:
                value = envelope.get(key)
                if isinstance(value, str):
                    body.string(field, value)
            body.boolean(4, envelope.get("retryable", False))
            body.boolean(5, envelope.get("terminal", False))
            if "pausable" in envelope:
                body.optional_boolean(12, envelope["pausable"])
            body.string(7, json.dumps(envelope.get("details", {}), sort_keys=True))
            seeds[case["id"]] = self.selected(self.ERROR_ENVELOPE, body)
        return seeds

    def seeds(self):
        seeds = {
            "negotiate": self.negotiate(),
            "invoke": self.invoke(),
            "invoke-batch": self.invoke_batch(),
        }
        seeds.update({f"stream-{name}": data for name, data in self.stream_commands().items()})
        seeds.update({f"error-{name}": data for name, data in self.error_envelopes().items()})
        return seeds


class ConnectJsonBodies:
    """Builds Connect JSON bodies prefixed by the route and content-type selector byte."""

    BODIES = {
        "/flektor.engine.v1.EngineService/Negotiate": "negotiate",
        "/flektor.control.v1.ControlService/RegisterGraphWorkflow": "register",
        "/flektor.control.v1.ControlService/ValidateGraphWorkflow": "register",
        "/flektor.control.v1.ControlService/StartExecution": "scoped",
        "/flektor.control.v1.ControlService/GetExecution": "scoped",
        "/flektor.control.v1.ControlService/ListExecutions": "scoped",
        "/flektor.control.v1.ControlService/PublishEvent": "event",
        "/flektor.control.v1.ControlService/SubmitControl": "scoped",
    }

    def __init__(self, protocol, ingress, document):
        self.hello = protocol["frames"]["hello"]
        self.ingress = ingress
        self.document = document

    @staticmethod
    def routes():
        source = ENTRY_POINTS.read_text(encoding="utf-8")
        block = source.split("const PATHS", 1)[1].split("];", 1)[0]
        return re.findall(r'"(/flektor\.[A-Za-z0-9_.]+/[A-Za-z]+)"', block)

    def body(self, kind):
        scope = {"namespace": "payments", "environment": "production"}
        if kind == "negotiate":
            return {
                "clientMinVersion": 1,
                "clientMaxVersion": 1,
                "capabilities": self.hello["capabilities"],
                "contractDigest": self.hello["contractDigest"],
                "productVersion": "1.0.0",
            }
        if kind == "register":
            return {"scope": scope, "workflowId": "orders", "document": self.document}
        if kind == "event":
            event = self.ingress["request"]["event"]
            return {
                "scope": scope,
                "eventId": event["eventId"],
                "eventName": event["eventType"],
                "correlationKey": event["correlationKey"],
                "payloadJson": base64.b64encode(FixtureSet.compact(event["payload"])).decode(),
                "occurredAt": event["occurredAt"],
            }
        return {"scope": scope, "executionId": "execution-1", "workflowId": "orders"}

    def seeds(self):
        routes = self.routes()
        seeds = {}
        for path, kind in self.BODIES.items():
            index = routes.index(path)
            for content_bit, label in ((0, "json"), (1, "connect")):
                name = f"{path.rsplit('/', 1)[1].lower()}-{label}"
                seeds[name] = bytes([(index << 1) | content_bit]) + FixtureSet.compact(
                    self.body(kind)
                )
        seeds["unrouted-empty-body"] = bytes([0])
        return seeds


class PortBridgeReplies:
    """Wraps fixture JSON in the reply envelopes a remote port bridge answers with."""

    REPLIES = {
        "health": {"ok": True, "status": "serving"},
        "capabilities": {"ports": ["http"], "capabilities": ["stream-activation-v1"]},
        "ack": {"transferId": "transfer-1", "highestContiguousSequence": 3, "receivedBytes": 96},
        "error": {
            "ok": False,
            "error": {"code": "UNAVAILABLE", "message": "fixture outage", "kind": "unavailable"},
        },
        "stream-open": {
            "streamId": "stream-1",
            "events": [{"type": "opened", "streamId": "stream-1"}],
        },
        "stream-poll": {
            "done": True,
            "events": [{"type": "item", "sequence": 1, "payload": {"ok": True}}],
        },
    }

    def seeds(self):
        seeds = {name: FixtureSet.compact(value) for name, value in self.REPLIES.items()}
        for fixture in ("capability-provider.json", "event-ingress.json"):
            payload = FixtureSet.json(fixture)
            seeds[f"payload-{fixture.removesuffix('.json')}"] = FixtureSet.compact(
                {"ok": True, "payload": payload}
            )
        return seeds


class ZstdRawFrame:
    """Wraps bytes in a valid zstd frame made of uncompressed (raw) blocks."""

    MAGIC = bytes.fromhex("28b52ffd")
    WINDOW_DESCRIPTOR = bytes([7 << 3])
    BLOCK_BYTES = 128 * 1024

    @classmethod
    def encode(cls, data):
        frame = bytearray(cls.MAGIC + b"\x00" + cls.WINDOW_DESCRIPTOR)
        blocks = [data[i : i + cls.BLOCK_BYTES] for i in range(0, len(data), cls.BLOCK_BYTES)]
        blocks = blocks or [b""]
        for index, chunk in enumerate(blocks):
            header = int(index == len(blocks) - 1) | (len(chunk) << 3)
            frame += header.to_bytes(3, "little") + chunk
        return bytes(frame)


class PluginArchives:
    """Builds ``tar.zst`` plugin packages, including malformed ones."""

    EXECUTABLE = b"\x00asm\x01\x00\x00\x00"

    def __init__(self, plugin_protocol):
        self.package = plugin_protocol["package"]

    @staticmethod
    def archive(entries):
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for name, content, kind, link in entries:
                info = tarfile.TarInfo(name)
                info.mtime = 0
                info.mode = 0o644
                info.type = kind
                info.linkname = link
                info.size = len(content) if kind == tarfile.REGTYPE else 0
                tar.addfile(info, io.BytesIO(content) if kind == tarfile.REGTYPE else None)
        return ZstdRawFrame.encode(buffer.getvalue())

    def manifest(self):
        executable = "plugin.wasm"
        return FixtureSet.compact(
            {
                "schema": "flektor.plugin-package/v1",
                "packageId": self.package["id"],
                "version": self.package["version"],
                "targetTriple": "",
                "lane": "wasm",
                "executable": executable,
                "engineCompatibility": ">=1.0.0",
                "protocolCompatibility": ">=1.0.0",
                "permissions": {
                    "network": [],
                    "filesystemRead": [],
                    "filesystemWrite": [],
                    "environment": [],
                    "subprocess": False,
                    "secrets": [],
                },
                "operators": [],
                "files": {executable: "sha256:" + hashlib.sha256(self.EXECUTABLE).hexdigest()},
                "provenance": {
                    "sourceRevision": "0000000000000000000000000000000000000000",
                    "repository": "https://example.invalid/fixture",
                    "builder": "fixture",
                },
            }
        )

    def seeds(self):
        regular = tarfile.REGTYPE
        manifest = ("manifest.json", self.manifest(), regular, "")
        return {
            "package": self.archive([manifest, ("plugin.wasm", self.EXECUTABLE, regular, "")]),
            "manifest-only": self.archive([manifest]),
            "empty": self.archive([]),
            "duplicate-path": self.archive([manifest, manifest]),
            "path-escape": self.archive([("../escape", b"x", regular, "")]),
            "symlink": self.archive([manifest, ("link", b"", tarfile.SYMTYPE, "manifest.json")]),
            "not-zstd": b"not a zstd frame",
        }


class PgOutputMessages:
    """Encodes one bounded pgoutput transaction with a relation and an insert."""

    @staticmethod
    def cstring(value):
        return value.encode("utf-8") + b"\x00"

    @staticmethod
    def frame(message):
        return struct.pack(">I", len(message)) + message

    def seeds(self):
        begin = b"B" + struct.pack(">QqI", 0, 0, 1)
        relation = (
            b"R"
            + struct.pack(">I", 42)
            + self.cstring("public")
            + self.cstring("orders")
            + b"d"
            + struct.pack(">H", 1)
            + b"\x00"
            + self.cstring("id")
            + struct.pack(">Ii", 20, -1)
        )
        value = b"1"
        insert = (
            b"I"
            + struct.pack(">I", 42)
            + b"N"
            + struct.pack(">H", 1)
            + b"t"
            + struct.pack(">I", len(value))
            + value
        )
        commit = b"C\x00" + struct.pack(">QQq", 0, 0, 0)
        return {
            "basic-insert": b"".join(
                self.frame(message) for message in (begin, relation, insert, commit)
            )
        }


class SeedCorpus:
    """Collects the seeds of every fuzz target and writes or verifies them on disk."""

    def __init__(self):
        protocol = FixtureSet.json("worker-protocol.json")
        ingress = FixtureSet.json("event-ingress.json")
        errors = FixtureSet.json("error-envelopes.json")
        document = FixtureSet.json("authoring-parity.json")
        self.targets = {
            "workflow_json": self.text_seeds("authoring-*.json", "connector-pilot.json"),
            "workflow_yaml": self.text_seeds(
                "authoring-*.yaml", "authoring-invalid-yaml/*.yaml", "connector-pilot.yaml"
            ),
            "engine_worker_command": WorkerFrames(protocol).seeds(),
            "engine_requests": EngineRequests(protocol, ingress, errors).seeds(),
            "connect_json_body": ConnectJsonBodies(protocol, ingress, document).seeds(),
            "port_bridge_json": PortBridgeReplies().seeds(),
            "plugin_package": PluginArchives(FixtureSet.json("plugin-protocol.json")).seeds(),
            "pgoutput_decoder": PgOutputMessages().seeds(),
            "decimal_formula": {
                "arithmetic": b"1 + 2",
                "rounding": b"round(1.2345, 2)",
                "tier2-root": b"sqrt(4)",
            },
        }

    @staticmethod
    def text_seeds(*patterns):
        seeds = {}
        for pattern in patterns:
            for path in FixtureSet.text_files(pattern):
                name = path.relative_to(FIXTURES).as_posix().replace("/", "-")
                content = path.read_bytes()
                seeds[name] = content
                converted = SeedCorpus.with_snake_case_version(content)
                if converted != content:
                    stem, extension = name.rsplit(".", 1)
                    seeds[f"{stem}-snake.{extension}"] = converted
        return seeds

    @staticmethod
    def with_snake_case_version(content):
        """The document model reads ``api_version``; fixtures spell it ``apiVersion``."""
        return content.replace(b'"apiVersion"', b'"api_version"').replace(
            b"apiVersion:", b"api_version:"
        )

    def files(self, targets=None):
        files = {}
        selected_targets = self.targets if targets is None else targets
        for target in selected_targets:
            seeds = self.targets[target]
            for name, content in seeds.items():
                SecretScanner.assert_clean(f"{target}/{name}", content)
                files[Path(target) / name] = content
        return files

    def write(self, targets=None):
        if targets is None and CORPUS.exists():
            shutil.rmtree(CORPUS)
        elif targets is not None:
            for target in targets:
                shutil.rmtree(CORPUS / target, ignore_errors=True)
        for relative, content in self.files(targets).items():
            destination = CORPUS / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(content)

    def differences(self, targets=None):
        expected = self.files(targets)
        existing = {
            path.relative_to(CORPUS): path.read_bytes()
            for path in CORPUS.rglob("*")
            if path.is_file()
            and (targets is None or path.relative_to(CORPUS).parts[0] in targets)
        } if CORPUS.exists() else {}
        return sorted(
            str(path) for path in set(expected) | set(existing) if expected.get(path) != existing.get(path)
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail when the corpus is out of date")
    parser.add_argument(
        "--target",
        action="append",
        choices=sorted(SeedCorpus().targets),
        help="limit generation or checking to this fuzz target (may be repeated)",
    )
    arguments = parser.parse_args()
    corpus = SeedCorpus()
    targets = set(arguments.target) if arguments.target else None
    if arguments.check:
        differences = corpus.differences(targets)
        if differences:
            print("seed corpus is out of date:", *differences, sep="\n  ", file=sys.stderr)
            return 1
        return 0
    corpus.write(targets)
    return 0


if __name__ == "__main__":
    sys.exit(main())
