"""A `docker run` that reads a here-document must keep standard input open."""

import re
import unittest
from pathlib import Path

RELEASE = Path(__file__).resolve().parents[1] / "release"
# One command with its continuation lines, up to the here-document it reads.
DOCKER_RUN = re.compile(r"^[ \t]*docker run(?:.*\\\n)*.*<<'", re.MULTILINE)


class ReleaseDockerScriptTest(unittest.TestCase):
    def test_every_here_document_reaches_its_container(self) -> None:
        # Arrange
        scripts = {path.name: path.read_text(encoding="utf-8") for path in RELEASE.glob("*.sh")}

        # Act
        commands = [(name, match.group()) for name, text in scripts.items() for match in DOCKER_RUN.finditer(text)]
        closed = [name for name, command in commands if not re.search(r"\s-i\s", command)]

        # Assert
        self.assertTrue(commands)
        self.assertEqual(closed, [])


if __name__ == "__main__":
    unittest.main()
