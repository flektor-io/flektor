from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path

from .models import ExternalProject


@dataclass(frozen=True)
class DocSnippet:
    language: str
    code: str


class DocSnippetRunner:
    def extract(self, markdown: Path) -> list[DocSnippet]:
        lines = markdown.read_text(encoding="utf-8").splitlines(keepends=True)
        snippets: list[DocSnippet] = []
        index = 0
        while index < len(lines):
            if lines[index].strip() != "<!-- run -->":
                index += 1
                continue
            index += 1
            while index < len(lines) and not lines[index].strip():
                index += 1
            if index >= len(lines) or not lines[index].startswith("```"):
                raise ValueError(f"run marker is not followed by a fenced code block: {markdown}")
            language = lines[index].strip()[3:]
            index += 1
            start = index
            while index < len(lines) and lines[index].strip() != "```":
                index += 1
            if index >= len(lines):
                raise ValueError(f"run-marked code block is not closed: {markdown}")
            snippets.append(DocSnippet(language, "".join(lines[start:index])))
            index += 1
        return snippets

    def run(self, snippet: DocSnippet, project: ExternalProject) -> str:
        if snippet.language != project.language:
            raise ValueError(
                f"{project.language} project cannot execute a {snippet.language} snippet"
            )
        if not project.source.resolve().is_relative_to(project.root.resolve()):
            raise ValueError("quickstart source file must be inside its external project")
        project.source.write_text(snippet.code, encoding="utf-8")
        outputs: list[str] = []
        for command in project.commands:
            result = subprocess.run(
                command,
                cwd=project.root,
                env=project.environment,
                check=False,
                capture_output=True,
                text=True,
            )
            if result.returncode != 0:
                details = "\n".join(
                    output.strip()
                    for output in (result.stdout, result.stderr)
                    if output.strip()
                )
                raise RuntimeError(
                    f"{project.language} quickstart command failed: {' '.join(command)}\n{details}"
                )
            outputs.append(result.stdout)
        return "\n".join(outputs)
