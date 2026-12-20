from __future__ import annotations

import difflib
import os
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from release_version_schema import ReleaseVersionError


@dataclass(frozen=True)
class FileChange:
    path: Path
    before: str
    after: str

    def diff(self) -> str:
        return "".join(
            difflib.unified_diff(
                self.before.splitlines(keepends=True),
                self.after.splitlines(keepends=True),
                fromfile=str(self.path),
                tofile=str(self.path),
            )
        )


class AtomicManifestWriter:
    @staticmethod
    def write(changes: Iterable[FileChange]) -> None:
        prepared: list[tuple[FileChange, str]] = []
        replaced: list[FileChange] = []
        try:
            for change in changes:
                temporary = AtomicManifestWriter._temporary(change.path, change.after)
                prepared.append((change, temporary))
            for change, temporary in prepared:
                os.replace(temporary, change.path)
                replaced.append(change)
        except OSError as error:
            rollback_errors = AtomicManifestWriter._rollback(replaced)
            detail = f"could not atomically update release manifests: {error}"
            if rollback_errors:
                detail += f"; rollback failed for {', '.join(rollback_errors)}"
            raise ReleaseVersionError(detail) from error
        finally:
            for _, temporary in prepared:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass

    @staticmethod
    def _temporary(path: Path, contents: str) -> str:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary.write(contents)
            temporary.flush()
            os.fsync(temporary.fileno())
            os.chmod(temporary.name, stat.S_IMODE(path.stat().st_mode))
            return temporary.name

    @classmethod
    def _rollback(cls, replaced: list[FileChange]) -> list[str]:
        errors = []
        for change in reversed(replaced):
            try:
                temporary = cls._temporary(change.path, change.before)
                os.replace(temporary, change.path)
            except OSError:
                errors.append(str(change.path))
        return errors
