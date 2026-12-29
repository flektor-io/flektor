from __future__ import annotations

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from wasm_size_report import WasmCodeReport, build_report


def encode_u32(value: int) -> bytes:
    encoded = bytearray()
    while value >= 0x80:
        encoded.append((value & 0x7F) | 0x80)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def encode_name(value: str) -> bytes:
    payload = value.encode("utf-8")
    return encode_u32(len(payload)) + payload


def section(section_id: int, payload: bytes) -> bytes:
    return bytes((section_id,)) + encode_u32(len(payload)) + payload


def wasm_fixture() -> tuple[bytes, int]:
    names = (
        "_ZN5alpha4func17h123456789abcdefE",
        "_RNvCs1234_4beta4func",
    )
    name_map = encode_u32(len(names)) + b"".join(
        encode_u32(index) + encode_name(name) for index, name in enumerate(names)
    )
    custom_name_section = encode_name("name") + b"\x01" + encode_u32(len(name_map)) + name_map
    bodies = (b"\x00\x0b", b"\x00\x41\x01\x0b")
    code_payload = encode_u32(len(bodies)) + b"".join(
        encode_u32(len(body)) + body for body in bodies
    )
    module = b"\x00asm\x01\x00\x00\x00" + section(0, custom_name_section) + section(10, code_payload)
    return module, len(code_payload)


class WasmSizeReportTests(unittest.TestCase):
    def test_wasm_report_attributes_v0_and_legacy_symbols(self) -> None:
        # Arrange
        module, _ = wasm_fixture()

        # Act
        sizes = WasmCodeReport(module).crate_sizes()

        # Assert
        self.assertEqual(sizes["alpha"], 3)
        self.assertEqual(sizes["beta"], 5)
        self.assertEqual(sizes["__body_bytes__"], 6)

    def test_crate_name_reads_a_base_62_disambiguator(self) -> None:
        # Arrange
        symbols = {
            "_RNvCsdWek8XHXUHv_12wasm_bindgen19___wbindgen_describe": "wasm_bindgen",
            "_RNvNvMs3C_CscvdoTg2l7se_6js_sysNtB8_5Array4from27___wbg_from": "js_sys",
        }

        # Act
        crates = {symbol: WasmCodeReport.crate_name(symbol) for symbol in symbols}

        # Assert
        self.assertEqual(crates, symbols)

    def test_report_matches_total_code_size(self) -> None:
        # Arrange
        module, expected_code_section_bytes = wasm_fixture()
        with TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.wasm"
            path.write_bytes(module)

            # Act
            report = build_report(path)

        # Assert
        self.assertEqual(report["codeSectionBytes"], expected_code_section_bytes)
        self.assertEqual(sum(report["crates"].values()), expected_code_section_bytes)
        self.assertEqual(report["functionBodyBytes"], 6)


if __name__ == "__main__":
    unittest.main()
