"""The Helm chart renders the same objects as the reviewed Kubernetes manifests."""

import json
import shutil
import subprocess
import unittest
from pathlib import Path

import yaml

SERVER = Path(__file__).resolve().parents[2] / "examples/deployment/server"
CHART = SERVER / "helm/flektor-server"


def normalize(documents):
    objects = {}
    for document in documents:
        if not document:
            continue
        metadata = document["metadata"]
        metadata.pop("annotations", None)
        pod = document.get("spec", {}).get("template", {}).get("metadata", {})
        pod.pop("annotations", None)
        for name, value in document.get("data", {}).items():
            document["data"][name] = json.loads(value)
        objects[(document["kind"], metadata["name"])] = document
    return objects


def manifests(*names):
    documents = []
    for name in names:
        documents.extend(yaml.safe_load_all((SERVER / "kubernetes" / name).read_text(encoding="utf-8")))
    return normalize(documents)


def render(*arguments):
    command = ["helm", "template", "flektor", str(CHART), *arguments]
    result = subprocess.run(command, check=True, capture_output=True, text=True)
    return normalize(yaml.safe_load_all(result.stdout))


@unittest.skipUnless(shutil.which("helm"), "helm is not installed")
class ServerHelmChartTest(unittest.TestCase):
    def test_durable_values_render_the_durable_manifests(self) -> None:
        # Arrange
        expected = manifests("migrate.yaml", "durable.yaml")

        # Act
        rendered = render()

        # Assert
        self.assertEqual(rendered, expected)

    def test_volatile_mode_renders_the_volatile_manifest(self) -> None:
        # Arrange
        expected = manifests("volatile.yaml")

        # Act
        rendered = render("--set", "mode=volatile", "--set", "replicas=3")

        # Assert
        self.assertEqual(rendered, expected)


if __name__ == "__main__":
    unittest.main()
