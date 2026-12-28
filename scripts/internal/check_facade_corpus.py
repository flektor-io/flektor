#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple


CORPUS_PATH = "sdk/metadata/conformance/facade-conformance.json"
CAPABILITY_MATRIX_PATH = "contracts/1.0.0/sdk-capability-matrix.json"
LANGUAGES = ("rust", "typescript")
MATRIX_LANGUAGES = LANGUAGES
OPERATIONS = {
    "registerGraph",
    "registerCode",
    "startScoped",
    "startWithFeatureDecisions",
    "consumeResultSuccess",
    "consumeResultFailure",
    "controlWithReceipt",
    "publishEventWithCursor",
    "nodeTest",
    "exportReplay",
    "observeTimeline",
    "effectiveConfig",
    "hostStatus",
    "hostStatusWithCluster",
    "invalidCapability",
    "malformedResponse",
    "errorProjection",
    "signal",
    "query",
    "update",
    "updateThenResult",
    "updateLostResponseRecovery",
    "executionVisibility",
    "scheduleRecoveryAndBackfill",
    "scheduleUnavailable",
    "migrationPlanApplyReceipt",
    "migrationLostApplyResponseRecovery",
    "migrationUnsupported",
    "batch",
    "batchExpiredPreview",
}
PROTECTED_NORMALIZATIONS = {
    "scope",
    "version",
    "idempotencykey",
    "error",
    "errors",
    "errorcode",
    "errormessage",
}


class FacadeCorpusError(Exception):
    pass


class CorpusCase:
    def __init__(self, payload: Mapping[str, Any]):
        self.payload = payload

    @property
    def case_id(self) -> str:
        return str(self.payload.get("id", ""))

    @property
    def capability_id(self) -> str:
        return str(self.payload.get("capabilityId", ""))

    @property
    def consumers(self) -> Sequence[str]:
        consumers = self.payload.get("consumers", ())
        return consumers if isinstance(consumers, list) else ()

    def matches_projection(self, actual: Any) -> bool:
        expected = self.payload.get("expected", {}).get("projection")
        if not isinstance(expected, dict):
            return False
        normalizations = set(self.payload.get("normalizations", []))
        return CorpusCase._matches(expected, actual, "", normalizations)

    @staticmethod
    def _matches(
        expected: Any,
        actual: Any,
        path: str,
        normalizations: Set[str],
    ) -> bool:
        if path in normalizations:
            return True
        if isinstance(expected, dict):
            return isinstance(actual, dict) and all(
                key in actual
                and CorpusCase._matches(
                    value,
                    actual[key],
                    f"{path}.{key}" if path else key,
                    normalizations,
                )
                for key, value in expected.items()
            )
        if isinstance(expected, list):
            return isinstance(actual, list) and len(expected) == len(actual) and all(
                CorpusCase._matches(
                    value,
                    actual[index],
                    f"{path}.{index}" if path else str(index),
                    normalizations,
                )
                for index, value in enumerate(expected)
            )
        return expected == actual


class FacadeCorpus:
    def __init__(
        self,
        root: Path,
        payload: Mapping[str, Any],
        capability_matrix: Mapping[str, Any],
    ):
        self.root = root.resolve()
        self.payload = payload
        self.capability_matrix = capability_matrix

    @classmethod
    def load(cls, root: Path) -> "FacadeCorpus":
        resolved_root = root.resolve()
        corpus_path = resolved_root / CORPUS_PATH
        matrix_path = resolved_root / CAPABILITY_MATRIX_PATH
        try:
            payload = json.loads(corpus_path.read_text(encoding="utf-8"))
            capability_matrix = json.loads(matrix_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise FacadeCorpusError(f"cannot load facade corpus inputs: {error}") from error
        if not isinstance(payload, dict) or not isinstance(capability_matrix, dict):
            raise FacadeCorpusError("facade corpus and capability matrix must be objects")
        corpus = cls(resolved_root, payload, capability_matrix)
        corpus.validate()
        return corpus

    @classmethod
    def from_data(
        cls,
        root: Path,
        payload: Mapping[str, Any],
        capability_matrix: Mapping[str, Any],
    ) -> "FacadeCorpus":
        corpus = cls(root, payload, capability_matrix)
        corpus.validate()
        return corpus

    def validate(self) -> None:
        if self.capability_matrix.get("schemaVersion") != 1:
            raise FacadeCorpusError("SDK capability matrix schemaVersion must be 1")
        matrix_languages = self.capability_matrix.get("languages")
        rows = self.capability_matrix.get("rows")
        if matrix_languages != list(MATRIX_LANGUAGES) or not isinstance(rows, list):
            raise FacadeCorpusError("SDK capability matrix has an unsupported language shape")
        capabilities = self._capabilities(rows)
        if len(capabilities) != len(rows):
            raise FacadeCorpusError("SDK capability matrix contains invalid or duplicate IDs")

        if self.payload.get("schemaVersion") != 1:
            raise FacadeCorpusError("facade corpus schemaVersion must be 1")
        cases = self.payload.get("cases")
        if not isinstance(cases, list) or not cases:
            raise FacadeCorpusError("facade corpus cases must be a non-empty array")
        case_ids: Set[str] = set()
        for case_payload in cases:
            self._validate_case(case_payload, case_ids, capabilities)
        if not any(
            case.get("operation") == "errorProjection"
            and case.get("id") == "error-projection-catalog-entry"
            and set(case.get("consumers", [])) == set(LANGUAGES)
            for case in cases
            if isinstance(case, dict)
        ):
            raise FacadeCorpusError(
                "facade corpus must require errorProjection in Rust and TypeScript"
            )
        self._validate_suite_evidence(self.payload.get("suiteEvidence", []), capabilities)

    def coverage(
        self,
        artifacts: Mapping[str, Mapping[str, Any]],
        required_capabilities: Optional[Set[str]] = None,
    ) -> Dict[str, List[str]]:
        self._validate_required_capability_coverage(
            self.payload["cases"],
            self._capabilities(self.capability_matrix["rows"]),
            required_capabilities,
        )
        cases = [CorpusCase(case) for case in self.payload["cases"]]
        coverage: Dict[str, List[str]] = {}
        for language in LANGUAGES:
            expected = {
                case.case_id for case in cases if language in case.consumers
            }
            artifact = artifacts.get(language)
            if not isinstance(artifact, Mapping):
                raise FacadeCorpusError(f"{language} facade lane artifact is missing")
            if artifact.get("status") != "passed":
                raise FacadeCorpusError(f"{language} facade lane did not pass")
            executed = artifact.get("executedCaseIds")
            if not isinstance(executed, list) or not all(
                isinstance(case_id, str) for case_id in executed
            ):
                raise FacadeCorpusError(f"{language} facade lane has invalid executed IDs")
            actual = set(executed)
            if len(actual) != len(executed):
                raise FacadeCorpusError(f"{language} facade lane reported duplicate case IDs")
            missing = sorted(expected - actual)
            unknown = sorted(actual - expected)
            if missing or unknown:
                raise FacadeCorpusError(
                    f"{language} facade case coverage differs: missing={missing}, unknown={unknown}"
                )
            coverage[language] = sorted(actual)
        return coverage

    @staticmethod
    def _capabilities(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Mapping[str, Any]]:
        return {
            row.get("id"): row
            for row in rows
            if isinstance(row, dict) and isinstance(row.get("id"), str)
        }

    def _validate_case(
        self,
        value: Any,
        case_ids: Set[str],
        capabilities: Mapping[str, Mapping[str, Any]],
    ) -> None:
        if not isinstance(value, dict):
            raise FacadeCorpusError("each facade case must be an object")
        case = CorpusCase(value)
        case_id = case.case_id
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", case_id):
            raise FacadeCorpusError(f"invalid facade case ID: {case_id!r}")
        if case_id in case_ids:
            raise FacadeCorpusError(f"duplicate facade case ID: {case_id}")
        case_ids.add(case_id)
        capability_id = case.capability_id
        capability = capabilities.get(capability_id)
        if capability is None:
            raise FacadeCorpusError(f"{case_id} references unknown capability: {capability_id}")
        if value.get("operation") not in OPERATIONS:
            raise FacadeCorpusError(f"{case_id} has an unknown operation")
        if not isinstance(value.get("input"), dict):
            raise FacadeCorpusError(f"{case_id} input must be an object")
        self._validate_calls(case_id, value)
        self._validate_expected(case_id, value.get("expected"))
        self._validate_consumers(case_id, case, capability)
        self._validate_normalizations(case_id, value.get("normalizations"))
        fixture_ref = value.get("fixtureRef")
        if fixture_ref is not None:
            self._validate_fixture_ref(case_id, fixture_ref)

    def _validate_calls(self, case_id: str, value: Mapping[str, Any]) -> None:
        calls = value.get("expectedCalls")
        responses = value.get("injectedResponses")
        if not isinstance(calls, list) or not isinstance(responses, list):
            raise FacadeCorpusError(f"{case_id} calls and injectedResponses must be arrays")
        call_methods: List[str] = []
        for call in calls:
            if (
                not isinstance(call, dict)
                or not isinstance(call.get("method"), str)
                or not call["method"]
                or not isinstance(call.get("request"), dict)
            ):
                raise FacadeCorpusError(f"{case_id} has an invalid expected call")
            call_methods.append(call["method"])
        response_methods: List[str] = []
        for response in responses:
            if (
                not isinstance(response, dict)
                or not isinstance(response.get("for"), str)
                or not response["for"]
                or ("response" not in response and "error" not in response)
            ):
                raise FacadeCorpusError(f"{case_id} has an invalid injected response")
            response_methods.append(response["for"])
        if Counter(call_methods) != Counter(response_methods):
            raise FacadeCorpusError(
                f"{case_id} has a call without a matching injected response"
            )

    def _validate_expected(self, case_id: str, expected: Any) -> None:
        if not isinstance(expected, dict):
            raise FacadeCorpusError(f"{case_id} expected must be an object")
        branches = [key for key in ("projection", "error") if key in expected]
        if len(branches) != 1 or not isinstance(expected[branches[0]], dict):
            raise FacadeCorpusError(f"{case_id} expected must define projection or error")

    def _validate_consumers(
        self,
        case_id: str,
        case: CorpusCase,
        capability: Mapping[str, Any],
    ) -> None:
        consumers = case.payload.get("consumers")
        if not isinstance(consumers, list) or not consumers:
            raise FacadeCorpusError(f"{case_id} has no SDK consumer")
        if len(consumers) != len(set(consumers)):
            raise FacadeCorpusError(f"{case_id} contains duplicate SDK consumers")
        for language in consumers:
            if language not in LANGUAGES:
                raise FacadeCorpusError(f"{case_id} has unknown SDK consumer: {language}")
            if language in MATRIX_LANGUAGES and capability.get(language) not in (
                "required",
                "optional",
            ):
                raise FacadeCorpusError(
                    f"{case_id} assigns {language} a non-applicable capability"
                )

    def _validate_normalizations(self, case_id: str, value: Any) -> None:
        if not isinstance(value, list) or not all(
            isinstance(path, str) and path.strip() for path in value
        ):
            raise FacadeCorpusError(f"{case_id} normalizations must be non-empty paths")
        paths = set(value)
        if len(paths) != len(value):
            raise FacadeCorpusError(f"{case_id} contains duplicate normalization paths")
        for path in paths:
            segments = re.split(r"[./\[\]]+", path.strip().lstrip("$"))
            protected = {
                re.sub(r"[^a-z]", "", segment.lower()) for segment in segments if segment
            } & PROTECTED_NORMALIZATIONS
            if protected:
                raise FacadeCorpusError(
                    f"{case_id} normalizes a protected field: {path}"
                )

    def _validate_fixture_ref(self, case_id: str, value: Any) -> None:
        if not isinstance(value, str) or not value:
            raise FacadeCorpusError(f"{case_id} fixtureRef must be a non-empty path")
        candidate = (self.root / value).resolve()
        try:
            candidate.relative_to(self.root)
        except ValueError as error:
            raise FacadeCorpusError(f"{case_id} fixtureRef escapes the repository") from error
        if not candidate.is_file():
            raise FacadeCorpusError(f"{case_id} references missing fixture: {value}")

    def _validate_suite_evidence(
        self,
        value: Any,
        capabilities: Mapping[str, Mapping[str, Any]],
    ) -> None:
        if not isinstance(value, list):
            raise FacadeCorpusError("suiteEvidence must be an array")
        seen: Set[Tuple[str, str]] = set()
        for entry in value:
            if not isinstance(entry, dict):
                raise FacadeCorpusError("suiteEvidence entries must be objects")
            language = entry.get("language")
            capability_id = entry.get("capabilityId")
            source = entry.get("source")
            test_name = entry.get("test")
            if language not in LANGUAGES or capability_id not in capabilities:
                raise FacadeCorpusError("suiteEvidence references an unknown SDK or capability")
            if capabilities[capability_id].get(language) != "required":
                raise FacadeCorpusError("suiteEvidence must cite a required capability")
            if not isinstance(source, str) or not isinstance(test_name, str) or not test_name:
                raise FacadeCorpusError("suiteEvidence needs a source and test name")
            path = (self.root / source).resolve()
            try:
                path.relative_to(self.root)
            except ValueError as error:
                raise FacadeCorpusError("suiteEvidence source escapes the repository") from error
            try:
                source_text = path.read_text(encoding="utf-8")
            except OSError as error:
                raise FacadeCorpusError(f"suiteEvidence source is missing: {source}") from error
            if test_name not in source_text:
                raise FacadeCorpusError(
                    f"suiteEvidence test is not present in {source}: {test_name}"
                )
            key = (language, capability_id)
            if key in seen:
                raise FacadeCorpusError(
                    f"duplicate suiteEvidence for {language}/{capability_id}"
                )
            seen.add(key)

    def _validate_required_capability_coverage(
        self,
        cases: Iterable[Mapping[str, Any]],
        capabilities: Mapping[str, Mapping[str, Any]],
        required_capabilities: Optional[Set[str]] = None,
    ) -> None:
        if required_capabilities is not None:
            unknown = sorted(required_capabilities - capabilities.keys())
            if unknown:
                raise FacadeCorpusError(
                    f"coverage references unknown capabilities: {', '.join(unknown)}"
                )
        evidence = {
            (entry["language"], entry["capabilityId"])
            for entry in self.payload.get("suiteEvidence", [])
            if isinstance(entry, dict)
            and isinstance(entry.get("language"), str)
            and isinstance(entry.get("capabilityId"), str)
        }
        covered = {
            (language, case.get("capabilityId"))
            for case in cases
            for language in case.get("consumers", [])
        }
        missing = sorted(
            (language, capability_id)
            for capability_id, row in capabilities.items()
            for language in MATRIX_LANGUAGES
            if (required_capabilities is None or capability_id in required_capabilities)
            and row.get(language) == "required"
            and (language, capability_id) not in covered
            and (language, capability_id) not in evidence
        )
        if missing:
            language, capability_id = missing[0]
            raise FacadeCorpusError(
                f"required capability lacks corpus or suite evidence: {language}/{capability_id}"
            )


def load_artifacts(root: Path) -> Dict[str, Mapping[str, Any]]:
    artifacts: Dict[str, Mapping[str, Any]] = {}
    for language in LANGUAGES:
        path = root / "target" / "conformance" / f"facade-{language}-cases.json"
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise FacadeCorpusError(f"cannot read {language} facade evidence: {error}") from error
        if not isinstance(value, dict):
            raise FacadeCorpusError(f"{language} facade evidence must be an object")
        artifacts[language] = value
    return artifacts


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Validate the shared SDK facade corpus")
    parser.add_argument("--coverage", action="store_true")
    parser.add_argument(
        "--require-capability",
        action="append",
        dest="required_capabilities",
        help="limit --coverage to a required capability ID; repeat to select several",
    )
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args(argv)
    if args.required_capabilities and not args.coverage:
        parser.error("--require-capability requires --coverage")
    try:
        corpus = FacadeCorpus.load(args.root)
        if args.coverage:
            artifacts = load_artifacts(corpus.root)
            required_capabilities = (
                set(args.required_capabilities) if args.required_capabilities else None
            )
            coverage = corpus.coverage(artifacts, required_capabilities)
            print(
                "Validated facade case coverage: "
                + ", ".join(f"{language}={len(ids)}" for language, ids in coverage.items())
            )
        else:
            print(f"Validated {len(corpus.payload['cases'])} shared facade cases")
    except FacadeCorpusError as error:
        print(f"facade corpus: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
