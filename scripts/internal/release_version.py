#!/usr/bin/env python3
"""Check or update the release version across published SDK manifests."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from release_versioning import ReleaseVersionError, ReleaseVersions


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--check", action="store_true", help="verify release manifests agree")
    actions.add_argument("--set", metavar="VERSION", help="update all release manifests")
    actions.add_argument(
        "--set-product",
        nargs=2,
        metavar=("PRODUCT", "VERSION"),
        help="update one independently versioned Rust contract product",
    )
    parser.add_argument("--tag", help="require the manifests to match a v-prefixed tag")
    parser.add_argument(
        "--first-release",
        "--first-release-from-this-tree",
        dest="first_release_from_this_tree",
        action="store_true",
        help="require the initial major version and its migration guide",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args()
    if args.tag and not args.check:
        parser.error("--tag requires --check")
    if args.first_release_from_this_tree and not args.check:
        parser.error("--first-release-from-this-tree requires --check")
    versions = ReleaseVersions(args.root)
    try:
        if args.set_product is not None:
            product, version = args.set_product
            changes = versions.set_product(product, version)
            diff = "".join(change.diff() for change in changes)
            if diff:
                print(diff, end="")
            else:
                print(f"{product} already uses {version}.")
            return 0
        if args.set is not None:
            changes = versions.set(args.set)
            diff = "".join(change.diff() for change in changes)
            if diff:
                print(diff, end="")
            else:
                print(f"Release manifests already use {args.set}.")
            return 0
        errors = versions.check(
            tag=args.tag,
            first_release=args.first_release_from_this_tree,
        )
        if errors:
            print("\n".join(errors), file=sys.stderr)
            return 1
        print(f"Release manifests agree on {versions.version()}.")
        return 0
    except ReleaseVersionError as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
