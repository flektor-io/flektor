#!/usr/bin/env python3
"""Attribute WebAssembly code-section bytes to Rust crates from function names."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Iterable


ROOT = Path(__file__).resolve().parents[2]
UNATTRIBUTED = "[unattributed]"
MODULE_OVERHEAD = "[module overhead]"
LEGACY_CRATE = re.compile(r"^_ZN([0-9]+)([A-Za-z_][A-Za-z0-9_]*)")
# The v0 crate root is `C`, a base-62 disambiguator such as `sdWek8XHXUHv_`, and the crate name.
V0_CRATE = re.compile(r"Cs[0-9A-Za-z]*_([0-9]+)([A-Za-z_][A-Za-z0-9_]*)")


class WasmFormatError(ValueError):
    """Raised when a WebAssembly section is truncated or malformed."""


class WasmCodeReport:
    """Read function names and code-section byte totals from a Wasm module."""

    def __init__(self, payload: bytes) -> None:
        self.payload = payload

    def crate_sizes(self) -> dict[str, int]:
        if self.payload[:8] != b"\x00asm\x01\x00\x00\x00":
            raise WasmFormatError("input is not a WebAssembly version 1 module")

        names: dict[int, str] = {}
        imported_functions = 0
        code_section: bytes | None = None
        for section_id, section in self._sections():
            if section_id == 2:
                imported_functions = self._imported_function_count(section)
            elif section_id == 0:
                self._read_function_names(section, names)
            elif section_id == 10:
                code_section = section
        if code_section is None:
            raise WasmFormatError("module has no code section")

        body_sizes, overhead_bytes = self._function_body_sizes(code_section)
        totals: defaultdict[str, int] = defaultdict(int)
        totals[MODULE_OVERHEAD] += overhead_bytes
        for local_index, (body_size, encoded_size) in enumerate(body_sizes):
            function_index = imported_functions + local_index
            crate = self.crate_name(names.get(function_index, ""))
            totals[crate] += encoded_size
            totals["__body_bytes__"] += body_size
        return dict(sorted(totals.items()))

    def _sections(self) -> Iterable[tuple[int, bytes]]:
        offset = 8
        while offset < len(self.payload):
            section_id = self.payload[offset]
            offset += 1
            section_size, offset = self._read_u32(self.payload, offset)
            end = offset + section_size
            if end > len(self.payload):
                raise WasmFormatError("section extends past end of module")
            yield section_id, self.payload[offset:end]
            offset = end

    @classmethod
    def _read_function_names(cls, section: bytes, names: dict[int, str]) -> None:
        name_size, offset = cls._read_u32(section, 0)
        end = offset + name_size
        if end > len(section):
            raise WasmFormatError("custom section name extends past section")
        custom_name = section[offset:end].decode("utf-8", errors="replace")
        if custom_name != "name":
            return
        offset = end
        while offset < len(section):
            subsection_id = section[offset]
            offset += 1
            subsection_size, offset = cls._read_u32(section, offset)
            subsection_end = offset + subsection_size
            if subsection_end > len(section):
                raise WasmFormatError("name subsection extends past custom section")
            if subsection_id == 1:
                cls._read_name_map(section[offset:subsection_end], names)
            offset = subsection_end

    @classmethod
    def _read_name_map(cls, payload: bytes, names: dict[int, str]) -> None:
        count, offset = cls._read_u32(payload, 0)
        for _ in range(count):
            function_index, offset = cls._read_u32(payload, offset)
            name_size, offset = cls._read_u32(payload, offset)
            end = offset + name_size
            if end > len(payload):
                raise WasmFormatError("function name extends past name map")
            names[function_index] = payload[offset:end].decode("utf-8", errors="replace")
            offset = end
        if offset != len(payload):
            raise WasmFormatError("name map contains trailing bytes")

    @classmethod
    def _imported_function_count(cls, payload: bytes) -> int:
        count, offset = cls._read_u32(payload, 0)
        functions = 0
        for _ in range(count):
            offset = cls._skip_name(payload, offset)
            offset = cls._skip_name(payload, offset)
            if offset >= len(payload):
                raise WasmFormatError("import entry has no kind")
            kind = payload[offset]
            offset += 1
            if kind == 0:
                functions += 1
                _, offset = cls._read_u32(payload, offset)
            elif kind == 1:
                offset += 1
                offset = cls._skip_limits(payload, offset)
            elif kind == 2:
                offset = cls._skip_limits(payload, offset)
            elif kind == 3:
                offset += 2
            elif kind == 4:
                offset += 1
                _, offset = cls._read_u32(payload, offset)
            else:
                raise WasmFormatError(f"unknown import kind {kind}")
            if offset > len(payload):
                raise WasmFormatError("import entry extends past section")
        if offset != len(payload):
            raise WasmFormatError("import section contains trailing bytes")
        return functions

    @classmethod
    def _skip_limits(cls, payload: bytes, offset: int) -> int:
        flags, offset = cls._read_u32(payload, offset)
        _, offset = cls._read_u32(payload, offset)
        if flags & 1:
            _, offset = cls._read_u32(payload, offset)
        return offset

    @classmethod
    def _skip_name(cls, payload: bytes, offset: int) -> int:
        size, offset = cls._read_u32(payload, offset)
        end = offset + size
        if end > len(payload):
            raise WasmFormatError("import name extends past section")
        return end

    @classmethod
    def _function_body_sizes(cls, payload: bytes) -> tuple[list[tuple[int, int]], int]:
        count, offset = cls._read_u32(payload, 0)
        overhead_bytes = offset
        result: list[tuple[int, int]] = []
        for _ in range(count):
            size_offset = offset
            body_size, offset = cls._read_u32(payload, offset)
            body_end = offset + body_size
            if body_end > len(payload):
                raise WasmFormatError("function body extends past code section")
            result.append((body_size, body_size + offset - size_offset))
            offset = body_end
        if offset != len(payload):
            raise WasmFormatError("code section contains trailing bytes")
        return result, overhead_bytes

    @staticmethod
    def _read_u32(payload: bytes, offset: int) -> tuple[int, int]:
        value = 0
        shift = 0
        while offset < len(payload) and shift < 35:
            byte = payload[offset]
            offset += 1
            value |= (byte & 0x7F) << shift
            if byte & 0x80 == 0:
                if value > 0xFFFFFFFF:
                    raise WasmFormatError("unsigned LEB128 value exceeds u32")
                return value, offset
            shift += 7
        raise WasmFormatError("truncated or oversized unsigned LEB128 value")

    @staticmethod
    def crate_name(function_name: str) -> str:
        if not function_name:
            return UNATTRIBUTED
        readable = function_name.split("::", 1)[0]
        if readable and not readable.startswith(("_R", "_ZN")):
            return readable
        legacy = LEGACY_CRATE.match(function_name)
        if legacy is not None:
            name = legacy.group(2)
            return name[: int(legacy.group(1))]
        v0 = V0_CRATE.search(function_name)
        if v0 is not None:
            name = v0.group(2)
            return name[: int(v0.group(1))]
        return UNATTRIBUTED


def markdown_report(report: dict[str, object]) -> str:
    rows = [
        "# WebAssembly code composition",
        "",
        f"Module: `{report['module']}`",
        f"Code section: {report['codeSectionBytes']} bytes; function bodies: {report['functionBodyBytes']} bytes.",
        "",
        "| Crate | Code-section bytes |",
        "| --- | ---: |",
    ]
    for crate, size in report["crates"].items():
        rows.append(f"| `{crate}` | {size:,} |")
    rows.extend(("",))
    return "\n".join(rows)


def build_report(path: Path) -> dict[str, object]:
    payload = path.read_bytes()
    sizes = WasmCodeReport(payload).crate_sizes()
    body_bytes = sizes.pop("__body_bytes__", 0)
    code_section_bytes = sum(sizes.values())
    return {
        "schemaVersion": 1,
        "module": str(path),
        "codeSectionBytes": code_section_bytes,
        "functionBodyBytes": body_bytes,
        "crates": sizes,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("module", type=Path)
    parser.add_argument("--json", type=Path, dest="json_path")
    parser.add_argument("--markdown", type=Path, dest="markdown_path")
    parser.add_argument("--require-attribution", action="store_true")
    arguments = parser.parse_args()
    try:
        report = build_report(arguments.module)
    except (OSError, WasmFormatError) as error:
        print(f"wasm_size_report: {error}", file=sys.stderr)
        return 2
    if arguments.require_attribution and report["crates"].get(UNATTRIBUTED, 0):
        print("wasm_size_report: code section contains functions without crate attribution", file=sys.stderr)
        return 2
    serialized = json.dumps(report, indent=2, sort_keys=True) + "\n"
    markdown = markdown_report(report)
    if arguments.json_path:
        arguments.json_path.parent.mkdir(parents=True, exist_ok=True)
        arguments.json_path.write_text(serialized, encoding="utf-8")
    else:
        sys.stdout.write(serialized)
    if arguments.markdown_path:
        arguments.markdown_path.parent.mkdir(parents=True, exist_ok=True)
        arguments.markdown_path.write_text(markdown, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
