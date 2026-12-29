from __future__ import annotations

import json
from pathlib import Path
from typing import Any


class ExpectedResult:
    def __init__(self, expected_file: Path) -> None:
        self.expected: Any = json.loads(expected_file.read_text(encoding="utf-8"))

    def validate(self, language: str, output: str) -> None:
        for line in reversed(output.splitlines()):
            try:
                actual = json.loads(line)
            except json.JSONDecodeError:
                continue
            if actual == self.expected:
                return
        raise ValueError(
            f"{language} quickstart did not print the expected JSON result "
            f"{json.dumps(self.expected, sort_keys=True)}"
        )
