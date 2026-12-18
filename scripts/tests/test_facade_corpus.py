import copy
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from check_facade_corpus import (
    LANGUAGES,
    MATRIX_LANGUAGES,
    CorpusCase,
    FacadeCorpus,
    FacadeCorpusError,
)


class FacadeCorpusTests(unittest.TestCase):
    def corpus_data(self):
        case = {
            "id": "start-scoped-success",
            "capabilityId": "execution-control",
            "operation": "startScoped",
            "input": {},
            "expectedCalls": [],
            "injectedResponses": [],
            "expected": {"projection": {"executionId": "execution-1"}},
            "normalizations": [],
            "consumers": list(LANGUAGES),
        }
        error_projection = {
            "id": "error-projection-catalog-entry",
            "capabilityId": "execution-control",
            "operation": "errorProjection",
            "input": {"scope": "engine", "code": "ADAPTER_FAILED", "message": "catalog parity"},
            "expectedCalls": [],
            "injectedResponses": [],
            "expected": {"projection": {"scope": "engine", "code": "ADAPTER_FAILED"}},
            "normalizations": [],
            "consumers": list(LANGUAGES),
        }
        matrix = {
            "schemaVersion": 1,
            "languages": list(MATRIX_LANGUAGES),
            "rows": [
                {
                    "id": "execution-control",
                    **{language: "required" for language in MATRIX_LANGUAGES},
                }
            ],
        }
        return {"schemaVersion": 1, "cases": [case, error_projection], "suiteEvidence": []}, matrix

    def load_corpus(self, root=None, payload=None, matrix=None):
        default_payload, default_matrix = self.corpus_data()
        return FacadeCorpus.from_data(
            root or Path.cwd(),
            payload or default_payload,
            matrix or default_matrix,
        )

    def test_corpus_with_duplicate_case_ids_is_rejected(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"].append(dict(payload["cases"][0]))

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "duplicate facade case ID"):
            act()

    def test_corpus_with_unknown_capability_is_rejected(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"][0]["capabilityId"] = "missing-capability"

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "unknown capability"):
            act()

    def test_corpus_requires_error_projection_in_every_sdk_lane(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"].pop()

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "must require errorProjection"):
            act()

    def test_corpus_with_missing_fixture_ref_is_rejected(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"][0]["fixtureRef"] = "contracts/missing.json"

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "references missing fixture"):
            act()

    def test_call_without_injected_response_is_rejected(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"][0]["expectedCalls"] = [
            {"method": "/control/StartExecution", "request": {}}
        ]

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "call without a matching"):
            act()

    def test_scope_and_error_fields_cannot_be_normalized(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"][0]["normalizations"] = ["$.scope.namespace"]

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "protected field"):
            act()

    def test_case_without_a_consumer_is_rejected(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"][0]["consumers"] = []

        # Act
        act = lambda: self.load_corpus(payload=payload, matrix=matrix)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "no SDK consumer"):
            act()

    def test_coverage_detects_a_missing_case_in_one_language(self):
        # Arrange
        corpus = self.load_corpus()
        artifacts = {
            language: {
                "status": "passed",
                "executedCaseIds": ["start-scoped-success", "error-projection-catalog-entry"],
            }
            for language in LANGUAGES
        }
        artifacts["typescript"]["executedCaseIds"] = ["start-scoped-success"]

        # Act
        act = lambda: corpus.coverage(artifacts)

        # Assert
        with self.assertRaisesRegex(FacadeCorpusError, "typescript facade case coverage differs"):
            act()

    def test_coverage_accepts_every_declared_case_for_each_sdk(self):
        # Arrange
        corpus = self.load_corpus()
        artifacts = {
            language: {
                "status": "passed",
                "executedCaseIds": ["start-scoped-success", "error-projection-catalog-entry"],
            }
            for language in LANGUAGES
        }

        # Act
        coverage = corpus.coverage(artifacts)

        # Assert
        self.assertEqual(set(coverage), set(LANGUAGES))
        self.assertTrue(
            all(ids == ["error-projection-catalog-entry", "start-scoped-success"] for ids in coverage.values())
        )

    def test_coverage_requires_case_or_existing_suite_evidence_for_required_capabilities(self):
        # Arrange
        payload, matrix = self.corpus_data()
        matrix["rows"].append(
            {
                "id": "advanced-control",
                **{language: "required" for language in MATRIX_LANGUAGES},
            }
        )
        corpus = self.load_corpus(payload=payload, matrix=matrix)
        artifacts = {
            language: {
                "status": "passed",
                "executedCaseIds": ["start-scoped-success", "error-projection-catalog-entry"],
            }
            for language in LANGUAGES
        }

        # Act
        act = lambda: corpus.coverage(artifacts)

        # Assert
        with self.assertRaisesRegex(
            FacadeCorpusError,
            "required capability lacks corpus or suite evidence: rust/advanced-control",
        ):
            act()

    def test_coverage_can_scope_required_capability_checks(self):
        # Arrange
        payload, matrix = self.corpus_data()
        matrix["rows"].append(
            {
                "id": "advanced-control",
                **{language: "required" for language in MATRIX_LANGUAGES},
            }
        )
        corpus = self.load_corpus(payload=payload, matrix=matrix)
        artifacts = {
            language: {
                "status": "passed",
                "executedCaseIds": ["start-scoped-success", "error-projection-catalog-entry"],
            }
            for language in LANGUAGES
        }

        # Act
        coverage = corpus.coverage(artifacts, {"execution-control"})

        # Assert
        self.assertEqual(set(coverage), set(LANGUAGES))
        self.assertTrue(
            all(ids == ["error-projection-catalog-entry", "start-scoped-success"] for ids in coverage.values())
        )

    def test_mutated_response_makes_the_runner_report_a_failing_case(self):
        # Arrange
        payload, _ = self.corpus_data()
        case = CorpusCase(copy.deepcopy(payload["cases"][0]))
        actual = {"executionId": "execution-1"}
        payload["cases"][0]["expected"]["projection"]["executionId"] = "mutated-id"
        mutated_case = CorpusCase(payload["cases"][0])

        # Act
        matches_original = case.matches_projection(actual)
        matches_mutation = mutated_case.matches_projection(actual)

        # Assert
        self.assertTrue(matches_original)
        self.assertFalse(matches_mutation)

    def test_fixture_reference_cannot_escape_the_repository(self):
        # Arrange
        payload, matrix = self.corpus_data()
        payload["cases"][0]["fixtureRef"] = "../../../../etc/passwd"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            # Act
            act = lambda: self.load_corpus(root=root, payload=payload, matrix=matrix)

            # Assert
            with self.assertRaisesRegex(FacadeCorpusError, "escapes the repository"):
                act()


if __name__ == "__main__":
    unittest.main()
