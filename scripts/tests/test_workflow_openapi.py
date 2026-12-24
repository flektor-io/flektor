from __future__ import annotations

import json
import unittest

from generate_workflow_openapi import OUTPUT, SOURCE, GenerationError, OpenApi, Proto


class WorkflowOpenApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.document = OpenApi(Proto(SOURCE.read_text(encoding="utf-8"))).document()

    def test_the_checked_in_document_is_current(self) -> None:
        self.assertEqual(json.loads(OUTPUT.read_text(encoding="utf-8")), self.document)

    def test_every_method_has_a_path_and_every_reference_resolves(self) -> None:
        self.assertEqual(
            [path.rsplit("/", 1)[1] for path in self.document["paths"]],
            ["Negotiate", "StartWorkflow", "GetWorkflowStatus", "TakeWorkflowResult"],
        )
        for reference in self.references(self.document):
            target = self.document
            for part in reference.removeprefix("#/").split("/"):
                target = target[part]

    def test_a_64_bit_integer_is_a_string_in_a_response(self) -> None:
        schemas = self.document["components"]["schemas"]
        response = schemas["NegotiateResponse"]["properties"]["maxResultWaitMs"]
        request = schemas["TakeWorkflowResultRequest"]["properties"]["waitMs"]
        self.assertEqual(response["type"], "string")
        self.assertEqual([form["type"] for form in request["oneOf"]], ["string", "integer"])

    def test_an_unsupported_construct_stops_the_generation(self) -> None:
        with self.assertRaises(GenerationError):
            Proto("message A {\n  map<string, string> values = 1;\n}\n")
        with self.assertRaises(GenerationError):
            OpenApi(Proto("message A {\n  bytes value = 1;\n}\n")).document()

    def references(self, value: object) -> list[str]:
        if isinstance(value, dict):
            nested = [found for item in value.values() for found in self.references(item)]
            return nested + ([value["$ref"]] if "$ref" in value else [])
        if isinstance(value, list):
            return [found for item in value for found in self.references(item)]
        return []


if __name__ == "__main__":
    unittest.main()
