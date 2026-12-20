#!/usr/bin/env python3
"""Verify SDK feature profiles stay within the six real Rust package owners."""

from __future__ import annotations

import re
import subprocess
import sys
from typing import NamedTuple


SDK_OWNERS = {
    "flektor-sdk",
    "flektor-plugin-sdk",
    "flektor-contracts",
    "flektor-core",
    "flektor-runtime",
    "flektor-host",
}


class ProductProfile(NamedTuple):
    package: str
    feature: str
    owners: frozenset[str]
    includes_code: bool = False
    includes_postgres: bool = False
    includes_plugin_manager: bool = False
    allows_testing: bool = False


ENGINE_PROFILE = frozenset(
    {"flektor-sdk", "flektor-contracts", "flektor-core", "flektor-plugin-sdk"}
)
HOST_PROFILE = ENGINE_PROFILE | {
    "flektor-host",
    "flektor-runtime",
}

PROFILES = (
    ProductProfile("flektor-sdk", "authoring", ENGINE_PROFILE),
    ProductProfile("flektor-sdk", "runtime", HOST_PROFILE, includes_plugin_manager=True),
    ProductProfile("flektor-sdk", "server", HOST_PROFILE, includes_plugin_manager=True),
    ProductProfile("flektor-sdk", "client", HOST_PROFILE),
    ProductProfile(
        "flektor-sdk", "postgres", HOST_PROFILE, includes_postgres=True,
        includes_plugin_manager=True,
    ),
    ProductProfile(
        "flektor-sdk", "code", HOST_PROFILE, includes_code=True,
        includes_plugin_manager=True,
    ),
    ProductProfile("flektor-sdk", "plugins", HOST_PROFILE, includes_plugin_manager=True),
    ProductProfile(
        "flektor-sdk", "testing", HOST_PROFILE, includes_plugin_manager=True,
        allows_testing=True,
    ),
    ProductProfile("flektor-sdk", "kernel", ENGINE_PROFILE),
    ProductProfile("flektor-sdk", "kernel-bindings", ENGINE_PROFILE),
    ProductProfile(
        "flektor-app-loopback", "runtime",
        HOST_PROFILE | {"flektor-app-loopback"}, includes_code=True,
        includes_postgres=True, includes_plugin_manager=True,
    ),
)

PRIVATE_INTEGRATION = re.compile(
    r"^(?:flektor-connector-|flektor-infrastructure-|flektor-provider-|"
    r"flektor-hosting-(?:support|testkit)|flektor-support-|sdk-connector-)"
)


RESOLVED_FEATURES = re.compile(r"\[([A-Za-z0-9_,.:/?+-]*)\](?: \(\*\))?$")


def package_features(tree: str) -> dict[str, set[str]]:
    """Map each package in a `{p} [{f}]` tree to the features Cargo resolved for it."""
    packages: dict[str, set[str]] = {}
    for line in tree.splitlines():
        words = line.split()
        if not words:
            continue
        match = RESOLVED_FEATURES.search(line.rstrip())
        features = set(match.group(1).split(",")) - {""} if match else set()
        packages.setdefault(words[0], set()).update(features)
    return packages


def check_profile(profile: ProductProfile) -> tuple[int, str]:
    command = [
        "cargo", "tree", "--locked", "-p", profile.package,
        "--no-default-features", "--features", profile.feature,
        "--edges", "normal", "--prefix", "none", "--format", "{p} [{f}]",
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        return result.returncode, result.stderr.strip()

    packages = package_features(result.stdout)
    names = set(packages)
    enabled = set().union(*packages.values())
    host_features = packages.get("flektor-host", set())
    expected_owners = set(profile.owners)
    present_owners = names & (SDK_OWNERS | {"flektor-app-loopback"})
    if present_owners != expected_owners:
        return 1, (
            f"owner graph mismatch: expected {', '.join(sorted(expected_owners))}; "
            f"found {', '.join(sorted(present_owners))}"
        )

    if profile.package == "flektor-sdk":
        private = sorted(name for name in names if PRIVATE_INTEGRATION.match(name))
        if private:
            return 1, f"private connector or infrastructure packages leaked into SDK: {', '.join(private)}"
        if "conformance" in enabled:
            return 1, "conformance feature is enabled"

    if profile.includes_code != ("code" in host_features):
        return 1, f"{profile.feature} has an unexpected Host Code feature"
    if profile.includes_plugin_manager != ("plugin-manager" in host_features):
        return 1, f"{profile.feature} has an unexpected plugin-manager feature"
    if profile.includes_postgres:
        if "sqlx-postgres" not in names:
            return 1, f"{profile.feature} must include SQLx PostgreSQL through Host"
    elif names & {"sqlx-postgres", "sqlx-mysql", "sqlx-sqlite", "libsqlite3-sys"}:
        return 1, f"{profile.feature} must exclude SQLx driver packages"

    has_testing = "testing" in enabled
    if has_testing != profile.allows_testing:
        return 1, f"{profile.feature} has an unexpected testing feature"
    return 0, f"{len(names)} packages; owners: {', '.join(sorted(present_owners))}"


def check_protocol_egress_separation() -> tuple[int, str]:
    measurements: list[str] = []
    for features in ("protocol", "protocol,egress"):
        command = [
            "cargo", "tree", "--locked", "-p", "flektor-sdk",
            "--no-default-features", "--features", features,
            "--edges", "normal,features", "--prefix", "none",
        ]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            return result.returncode, result.stderr.strip()
        inverted = subprocess.run(
            command[:-2] + ["--invert", "flektor-contracts"],
            capture_output=True, text=True, check=False,
        )
        if inverted.returncode != 0:
            return inverted.returncode, inverted.stderr.strip()
        enables_egress = features.endswith(",egress")
        has_contract_egress = 'flektor-contracts feature "http-egress"' in inverted.stdout
        has_host_egress = 'flektor-host feature "egress"' in inverted.stdout
        if has_contract_egress != enables_egress or has_host_egress != enables_egress:
            expected = "enable" if enables_egress else "exclude"
            return 1, f"{features} must {expected} HTTP egress features"
        measurements.append(features)
    return 0, ", ".join(measurements)


def main() -> int:
    for profile in PROFILES:
        code, detail = check_profile(profile)
        label = f"{profile.package}/{profile.feature}"
        if code != 0:
            print(f"{label}: failed: {detail}", file=sys.stderr)
            return code
        print(f"{label}: passed ({detail})")
    code, detail = check_protocol_egress_separation()
    if code != 0:
        print(f"protocol/egress separation: failed: {detail}", file=sys.stderr)
        return code
    print(f"protocol/egress separation: passed ({detail})")
    print(f"Verified {len(PROFILES) - 1} SDK and one native runtime package graph.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
