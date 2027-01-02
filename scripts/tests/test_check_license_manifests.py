import hashlib
import importlib.util
import io
import json
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))
SCRIPT = ROOT / "scripts/internal/check_license_manifests.py"
SPEC = importlib.util.spec_from_file_location("check_license_manifests", SCRIPT)
check = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = check
SPEC.loader.exec_module(check)


class LicenseManifestTests(unittest.TestCase):
    def test_accepts_all_manifests_declaring_mit_and_identical_license_copies(self):
        # Arrange
        checker = check.LicenseChecker(ROOT)

        # Act
        errors = checker.run()

        # Assert
        self.assertEqual(errors, [])

    def test_rejects_non_mit_package_metadata(self):
        # Arrange
        policy = check.LicensePolicy(b"MIT License", "")

        # Act
        accepted = policy.accepts("Apache-2.0")

        # Assert
        self.assertFalse(accepted)

    def test_rejects_license_copy_with_different_bytes(self):
        # Arrange
        license_bytes = b"MIT License\n"
        policy = check.LicensePolicy(license_bytes, hashlib.sha256(license_bytes).hexdigest())

        # Act
        matches = policy.matches(b"MIT License\r\n")

        # Assert
        self.assertFalse(matches)


    def test_reports_a_notice_for_a_version_that_is_not_locked(self):
        # Arrange
        checker = check.LicenseChecker(ROOT)

        # Act
        errors = checker.stale_components("NOTICES", "tokio 0.0.1 (Rust)\n  License: MIT\n")

        # Assert
        self.assertEqual(len(errors), 1)
        self.assertIn("tokio 0.0.1", errors[0])


    def test_reports_a_publishable_package_without_license_files(self):
        # Arrange
        checker = check.LicenseChecker(ROOT)
        with tempfile.TemporaryDirectory() as temporary:
            package = Path(temporary)

            # Act
            errors = checker.package_files(package)

        # Assert
        self.assertEqual(len(errors), 2)
        self.assertIn("LICENSE", errors[0])
        self.assertIn("THIRD-PARTY-NOTICES.txt", errors[1])


class ReleaseArtifactLicenseTests(unittest.TestCase):
    def test_accepts_all_staged_artifacts_with_identical_mit_license(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            artifact_root = Path(temporary)
            license_bytes = b"MIT License\nCopyright (c) 2026 Flektor contributors\n"
            write_release_artifacts(artifact_root, license_bytes)
            policy = check.LicensePolicy.from_file(write_root_license(artifact_root, license_bytes))

            # Act
            errors = check.ArtifactLicenseChecker(artifact_root, policy).run()

        # Assert
        self.assertEqual(errors, [])

    def test_package_smoke_rejects_missing_license_from_npm_tarball(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            artifact_root = Path(temporary)
            license_bytes = b"MIT License\nCopyright (c) 2026 Flektor contributors\n"
            write_release_artifacts(artifact_root, license_bytes, omit_npm_license=True)
            policy = check.LicensePolicy.from_file(write_root_license(artifact_root, license_bytes))

            # Act
            errors = check.ArtifactLicenseChecker(artifact_root, policy).run()

        # Assert
        self.assertIn("npm tarball flektor-sdk.tgz is missing LICENSE", errors)

    def test_package_smoke_rejects_missing_third_party_notices_from_npm_tarball(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            artifact_root = Path(temporary)
            license_bytes = b"MIT License\nCopyright (c) 2026 Flektor contributors\n"
            write_release_artifacts(artifact_root, license_bytes, omit_npm_notices=True)
            policy = check.LicensePolicy.from_file(write_root_license(artifact_root, license_bytes))

            # Act
            errors = check.ArtifactLicenseChecker(artifact_root, policy).run()

        # Assert
        self.assertIn(
            "npm tarball flektor-sdk.tgz is missing THIRD-PARTY-NOTICES.txt",
            errors,
        )

    def test_runtime_archives_require_the_root_license_and_profile_notices(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            artifact_root = Path(temporary)
            license_bytes = b"MIT License\nCopyright (c) 2026 Flektor contributors\n"
            write_release_artifacts(
                artifact_root,
                license_bytes,
                omit_native_license=True,
                omit_native_notices=True,
            )
            policy = check.LicensePolicy.from_file(write_root_license(artifact_root, license_bytes))

            # Act
            errors = check.ArtifactLicenseChecker(artifact_root, policy).run()

        # Assert
        self.assertTrue(any("archive is missing LICENSE" in error for error in errors))
        self.assertTrue(any("archive is missing THIRD-PARTY-NOTICES.txt" in error for error in errors))


def write_root_license(root: Path, license_bytes: bytes) -> Path:
    path = root / "LICENSE"
    path.write_bytes(license_bytes)
    return path


def write_tar(path: Path, files: dict[str, bytes]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(path, "w:gz") as archive:
        for name, contents in files.items():
            entry = tarfile.TarInfo(name)
            entry.size = len(contents)
            archive.addfile(entry, io.BytesIO(contents))


def write_release_artifacts(
    root: Path,
    license_bytes: bytes,
    omit_npm_license: bool = False,
    omit_npm_notices: bool = False,
    omit_native_license: bool = False,
    omit_native_notices: bool = False,
) -> None:
    notices = b"THIRD-PARTY-NOTICES\nMIT License\n"
    write_tar(
        root / "rust/flektor-sdk.crate",
        {
            "flektor-sdk-1.0.0/LICENSE": license_bytes,
            "flektor-sdk-1.0.0/THIRD-PARTY-NOTICES.txt": notices,
            "flektor-sdk-1.0.0/Cargo.toml": b'[package]\nlicense = "MIT"\n',
        },
    )
    npm_files = {
        "package/package.json": b'{"license":"MIT"}',
    }
    if not omit_npm_notices:
        npm_files["package/THIRD-PARTY-NOTICES.txt"] = notices
    if not omit_npm_license:
        npm_files["package/LICENSE"] = license_bytes
    write_tar(root / "typescript/flektor-sdk.tgz", npm_files)
    support = json.loads((ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
    artifact_profile = support["artifact"]["profile"]
    for target in support["targets"]:
        if not target.get("release", True):
            continue
        archive_path = root / "native" / f"flektor-native-host-{target['triple']}-{artifact_profile}.zip"
        archive_path.parent.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(archive_path, "w") as archive:
            archive.writestr(target["library"], b"bridge")
            archive.writestr(target["processHost"], b"process Host")
            archive.writestr("bridge-manifest.json", b"{}")
            archive.writestr("provenance.json", b"{}")
            if not omit_native_notices:
                archive.writestr("THIRD-PARTY-NOTICES.txt", notices)
            if not omit_native_license:
                archive.writestr("LICENSE", license_bytes)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
