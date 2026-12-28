from __future__ import annotations

import json
import os
import re
import tempfile
from pathlib import Path
from typing import Sequence

from .artifacts import ArtifactBuilder
from .models import ArtifactSet, QuickstartSpec
from .projects import ProjectBoundary, ProjectInstaller
from .results import ExpectedResult
from .snippets import DocSnippet, DocSnippetRunner


LANGUAGES = ("rust", "typescript")
STABLE_LANGUAGES = LANGUAGES


class QuickstartVerifier:
    def __init__(
        self,
        languages: Sequence[str],
        workdir: Path | None = None,
        include_connectors: bool = False,
    ) -> None:
        self.repository_root = Path(__file__).resolve().parents[3]
        self.languages = tuple(languages)
        unknown = set(self.languages) - set(LANGUAGES)
        if unknown:
            raise ValueError("unsupported quickstart languages: " + ", ".join(sorted(unknown)))
        if not self.languages:
            raise ValueError("at least one quickstart language is required")
        self.workdir = (workdir or Path(tempfile.gettempdir()) / "flektor-quickstarts").resolve()
        if self.workdir.is_relative_to(self.repository_root):
            raise ValueError("quickstart workdir must be outside the repository checkout")
        self.example_root = self.repository_root / "examples/quickstart"
        self.guide_root = self.repository_root / "docs/getting-started"
        self.specs = self._specs()
        self.boundary = ProjectBoundary(self.repository_root)
        self.installer = ProjectInstaller(self.repository_root, self.boundary)
        self.snippets = DocSnippetRunner()
        self.expected = ExpectedResult(self.example_root / "expected.json")
        self.include_connectors = include_connectors
        self.connector_spec = QuickstartSpec(
            language="rust",
            project=self.repository_root / "examples/connectors/minimal-rust",
            source=self.repository_root / "examples/connectors/minimal-rust/src/main.rs",
            guide=self.repository_root / "docs/guides/write-a-connector.md",
        )

    def run(self) -> None:
        self._validate_repository_examples()
        if "typescript" in self.languages:
            os.environ.setdefault(
                "FLEKTOR_NATIVE_RUNTIME_ASSET_DIR",
                str(self.repository_root / "target/sdk-host-assets"),
            )
        artifact_root = self.repository_root / "target/quickstarts/artifacts"
        artifact_languages = self.languages
        if self.include_connectors and "rust" not in artifact_languages:
            artifact_languages = (*artifact_languages, "rust")
        artifacts = ArtifactBuilder(self.repository_root, artifact_root).build(artifact_languages)
        self.workdir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="flektor-quickstart-", dir=self.workdir
        ) as temporary:
            temporary_root = Path(temporary)
            for spec in self.specs:
                snippet = self._snippet_for(spec)
                project = self.installer.prepare(spec, temporary_root, artifacts)
                output = self.snippets.run(snippet, project)
                self.expected.validate(spec.language, output)
                print(f"verified quickstart: {spec.language}", flush=True)
            if self.include_connectors:
                self._run_connector_example(temporary_root, artifacts)

    def _run_connector_example(self, temporary_root: Path, artifacts: ArtifactSet) -> None:
        if self.connector_spec.guide is None:
            raise ValueError("connector guide path is missing")
        snippets = self.snippets.extract(self.connector_spec.guide)
        if len(snippets) != 1 or snippets[0].language != "rust":
            raise ValueError("connector guide must contain one run-marked Rust example")
        source = self.connector_spec.source.read_text(encoding="utf-8")
        if snippets[0].code not in source:
            raise ValueError("connector guide example is not an excerpt of its standalone source")
        self.boundary.validate(self.connector_spec.project, require_external=False)
        connector_root = temporary_root / "connector"
        connector_root.mkdir()
        project = self.installer.prepare(self.connector_spec, connector_root, artifacts)
        self.snippets.run(DocSnippet("rust", source), project)
        print("verified connector guide example", flush=True)

    def _validate_repository_examples(self) -> None:
        workflow = (self.example_root / "workflow.yaml").read_bytes()
        expected = (self.example_root / "expected.json").read_bytes()
        for spec in self.specs:
            if (spec.project / "workflow.yaml").read_bytes() != workflow:
                raise ValueError(f"{spec.language} quickstart workflow differs from the shared file")
            for fixture in (
                "testing-workflow.yaml",
                "testing-delay-workflow.yaml",
                "testing-compensation-workflow.yaml",
            ):
                shared_fixture = (self.example_root / "rust" / fixture).read_bytes()
                if (spec.project / fixture).read_bytes() != shared_fixture:
                    raise ValueError(
                        f"{spec.language} {fixture} differs from the shared file"
                    )
            if (spec.project / "expected.json").read_bytes() != expected:
                raise ValueError(f"{spec.language} expected result differs from the shared file")
            self.boundary.validate(spec.project, require_external=False)
            snippet = self._snippet_for(spec)
            if snippet.language != spec.language:
                raise ValueError(f"{spec.language} source example resolves as {snippet.language}")
            if snippet.code != spec.source.read_text(encoding="utf-8"):
                raise ValueError(f"{spec.language} example differs from its standalone source")
            if spec.language == "rust":
                self._validate_rust_guide_manifest(spec)
            self._validate_managed_local_host(spec)

    def _snippet_for(self, spec: QuickstartSpec) -> DocSnippet:
        if spec.guide is None:
            return DocSnippet(spec.language, spec.source.read_text(encoding="utf-8"))
        snippets = self.snippets.extract(spec.guide)
        if len(snippets) != 1:
            raise ValueError(f"{spec.language} guide must contain one run-marked code block")
        return snippets[0]

    @staticmethod
    def _validate_managed_local_host(spec: QuickstartSpec) -> None:
        source = spec.source.read_text(encoding="utf-8")
        if not re.search(r"\b(?:create|Create|createBlocking)\s*\(", source):
            raise ValueError(f"{spec.language} quickstart must create a managed local Host")
        if re.search(r"\b(?:connect|Connect|connectBlocking)\s*\(", source):
            raise ValueError(f"{spec.language} quickstart must not require a remote Host")

    @staticmethod
    def _validate_rust_guide_manifest(spec: QuickstartSpec) -> None:
        if spec.guide is None:
            raise ValueError("Rust quickstart guide path is missing")
        guide = spec.guide.read_text(encoding="utf-8")
        manifests = re.findall(r"(?ms)^```toml\s*\n(.*?)^```", guide)
        if len(manifests) != 1:
            raise ValueError("Rust quickstart guide must contain one TOML dependency manifest")
        project_manifest = (spec.project / "Cargo.toml").read_text(encoding="utf-8")
        QuickstartVerifier._validate_rust_manifest_dependencies(manifests[0], project_manifest)

    @staticmethod
    def _validate_rust_manifest_dependencies(guide_manifest: str, project_manifest: str) -> None:
        guide_dependencies = QuickstartVerifier._cargo_dependency_lines(guide_manifest)
        project_dependencies = QuickstartVerifier._cargo_dependency_lines(project_manifest)
        if guide_dependencies != project_dependencies:
            raise ValueError("Rust quickstart guide dependencies differ from its Cargo.toml")

    @staticmethod
    def _cargo_dependency_lines(manifest: str) -> tuple[str, ...]:
        section = re.search(r"(?ms)^\[dependencies\]\s*\n(.*?)(?=^\[|\Z)", manifest)
        if section is None:
            raise ValueError("Rust quickstart manifest is missing [dependencies]")
        return tuple(
            re.sub(r"\s+", " ", line.split("#", maxsplit=1)[0].strip())
            for line in section.group(1).splitlines()
            if line.split("#", maxsplit=1)[0].strip()
        )

    def _specs(self) -> tuple[QuickstartSpec, ...]:
        source_paths = {
            "rust": Path("src/main.rs"),
            "typescript": Path("src/main.ts"),
        }
        return tuple(
            QuickstartSpec(
                language=language,
                project=self.example_root / language,
                source=self.example_root / language / source_paths[language],
                guide=self.guide_root / f"{language}.md",
            )
            for language in self.languages
        )
