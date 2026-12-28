from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping


@dataclass(frozen=True)
class QuickstartSpec:
    language: str
    project: Path
    source: Path
    guide: Path | None


@dataclass(frozen=True)
class ArtifactSet:
    paths: Mapping[str, Path]

    def for_language(self, language: str) -> Path:
        try:
            return self.paths[language]
        except KeyError as error:
            raise ValueError(f"no built SDK artifact for {language}") from error


@dataclass
class ExternalProject:
    language: str
    root: Path
    source: Path
    commands: tuple[tuple[str, ...], ...]
    environment: dict[str, str] = field(default_factory=dict)
