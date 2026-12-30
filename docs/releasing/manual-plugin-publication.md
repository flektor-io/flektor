# Manual connector package publication

This procedure builds, verifies, and publishes the connector package catalog locally with GitHub
CLI. It is the connector-signing appendix to the single [0.1.0 manual release runbook](0.1.0-manual-runbook.md).
For 0.1.0, use its package, SBOM, index-signing, and checksum steps only. Skip this page's
connector-only release inventory and GitHub upload sections: the 0.1.0 runbook signs one inventory
for the complete release and creates the single GitHub Release. This guide does not run GitHub
Actions or publish npm packages. Run the shell snippets in Bash, use a clean
reviewed release commit, and publish a tag once. On
macOS, use Homebrew OpenSSL 3 for certificate verification and signing; the system `/usr/bin/openssl`
is LibreSSL and does not support the Ed25519 operations used here. Install the formula if needed,
then put it first in `PATH` for the full session:

```sh
brew install openssl@3  # only if it is not installed already
export PATH="$(brew --prefix openssl@3)/bin:$PATH"
openssl version
```

Confirm that the version output starts with `OpenSSL 3`; do not continue if it reports `LibreSSL`.

## Distribution endpoints

The release configuration establishes two destinations. `scripts/internal/publish_plugin_packages.py`
uses the catalog repository plus `/releases/download/<tag>` for package URLs; the release workflow
passes that same GitHub Release base URL explicitly. `flektorctl components prepare` reads the
GitHub Pages index first, because renewals update only that copy. It uses `index.json` and
`index.json.sig` from the latest GitHub Release if the Pages pair is missing, expired, or older than
the sequence that it already accepted. This manual procedure puts the signed index beside the
versioned package assets in the GitHub Release, so it does not require GitHub Actions or a Pages
deployment.

For tag `v0.1.0`, the final URLs are:

```text
https://github.com/flektor-io/flektor/releases/latest/download/index.json
https://github.com/flektor-io/flektor/releases/latest/download/index.json.sig
https://github.com/flektor-io/flektor/releases/download/v0.1.0/<asset-name>
```

The latest-release URLs are stable resolver entry points. Package assets stay under the immutable,
version-specific tag URL. The signed index binds each package URL to its SHA-256 and exact byte
count.

## Current target handoff

The first-release catalog declares 87 package/target variants: 14 for macOS arm64, 15 for each of
the four Linux targets, and 13 for Windows x64. Build macOS and all Linux targets on the M5 MacBook;
the GNU targets use manylinux 2.28 Docker images and the musl targets use Alpine Docker images.
Build Windows variants on the Windows 11 x64 PC. macOS Intel and Windows ARM64 are not release
targets. Rebuild from the exact tagged source commit; older artifacts are not release candidates.

The signed index records the asset names, byte counts, hashes and final URLs of each package.

## Build on native target machines

Use the same clean tag commit and pinned release toolchain (`cargo +1.100.1`) on every builder.
Each invocation runs the provider library tests, builds the release sidecar, and captures metadata
from that binary. Build each target in its declared machine, architecture, and libc environment; do
not invent or copy metadata for an unbuilt target. For a Windows handoff, transfer each verified
`dist/plugin-builds/<package-id>/<target>/binary` and `package-metadata.json`, plus the build log,
source SHA, and SHA-256 listing.

Before starting a local Cargo build, check the free space on the build volume. Stop before starting
if less than 35 GiB is free, and stop the active Cargo command if free space drops below 35 GiB. Do
not allow the volume to fall below 30 GiB. Once Cargo has stopped, run `cargo clean` only if the
space is occupied by disposable Cargo output in this checkout; retain the staged `dist/plugin-builds`
handoff files.

```sh
# macOS arm64 builder
df -h .
# Keep personal paths out of the published binaries.
export RUSTFLAGS="--remap-path-prefix $PWD=/flektor \
--remap-path-prefix ${CARGO_HOME:-$HOME/.cargo}=/cargo \
--remap-path-prefix ${RUSTUP_HOME:-$HOME/.rustup}=/rustup"
python3.15 scripts/release/build_plugin_sidecars.py aarch64-apple-darwin
unset RUSTFLAGS

# Linux x86_64 GNU, built in Docker on a computer with an x64 processor
scripts/release/build_plugin_sidecars_docker.sh x86_64-unknown-linux-gnu

# Linux arm64 GNU, built natively in Docker from the M5 MacBook
scripts/release/build_plugin_sidecars_docker.sh aarch64-unknown-linux-gnu

# Linux x64 musl, built in Alpine Docker on a computer with an x64 processor
scripts/release/build_plugin_sidecars_alpine.sh x86_64-unknown-linux-musl

# Linux arm64 musl, built natively in Alpine Docker from the M5 MacBook
scripts/release/build_plugin_sidecars_alpine.sh aarch64-unknown-linux-musl

# Windows x64 builder (run on the Windows PC, in PowerShell with the x64 Visual Studio environment)
# Keep personal paths out of the published binaries.
$cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { "$env:USERPROFILE\.cargo" }
$rustupHome = if ($env:RUSTUP_HOME) { $env:RUSTUP_HOME } else { "$env:USERPROFILE\.rustup" }
$env:CARGO_ENCODED_RUSTFLAGS = @(
  "$PWD=/flektor", "$cargoHome=/cargo", "$rustupHome=/rustup" |
    ForEach-Object { "--remap-path-prefix"; $_ }
) -join [char]0x1f
py -3.15 scripts/release/build_plugin_sidecars.py x86_64-pc-windows-msvc
Remove-Item Env:CARGO_ENCODED_RUSTFLAGS
```

The Shell provider declares the four Linux targets. The build helper reads the matrix from
`plugins/manager/publication-catalog.json`; it rejects an undeclared target. Its Linux invocation
also runs provider tests. `build_plugin_sidecars.py TARGET --part INDEX/COUNT` builds one share of the
packages; the release workflow uses two parts for Windows. Stop if a test fails. The x64 emulation of Docker Desktop on Apple Silicon has no
Landlock, so the Shell tests always fail there. Copy the
resulting staged files into one clean release checkout only after checking the transferred SHA-256
values and confirming the source SHA matches the release tag.

## Package and verify the complete catalog

Set these shell values to the reviewed tag and its commit. Keep the signing key in the release
owner's approved offline key storage; never put its contents in the repository or command history.

```sh
TAG=v0.1.0
SOURCE_SHA="$(git rev-parse HEAD)"
OUT=dist/plugin-publication
BASE_URL="https://github.com/flektor-io/flektor/releases/download/${TAG}"
test -z "$(git status --porcelain)"
test "$(git rev-parse "$TAG^{commit}")" = "$SOURCE_SHA"
```

Check the provider versions and production trust bundle, fetch the latest signed index for sequence
continuity, then build all 87 archives and the index. The package command fails closed if any
catalog target is missing, if sidecar identity differs from the catalog, or if production roots are
invalid.

**Trust validation:** `python3.15 scripts/internal/publish_plugin_packages.py --check --for-release`
passes with OpenSSL 3.5.10 and validates all 15 catalog entries and the checked-in root-certified
release key. Running the check with macOS `/usr/bin/openssl` (LibreSSL 3.3.6) reports a misleading
certificate mismatch because that implementation cannot verify this Ed25519 signature. Keep
Homebrew OpenSSL 3 first in `PATH`. This check validates the public trust bundle; it does not prove
that the corresponding release private key is available for signing. Do not bypass or weaken
certificate validation.

```sh
python3.15 scripts/internal/publish_plugin_packages.py --check --for-release
python3 scripts/internal/fetch_plugin_registry.py --output-dir target/previous-plugin-index

previous_args=()
if test -s target/previous-plugin-index/index.json; then
  previous_args+=(--previous-index target/previous-plugin-index/index.json)
fi

  python3.15 scripts/internal/publish_plugin_packages.py \
  --output "$OUT" \
  --archives-dir "$OUT/packages" \
  --builds-dir dist/plugin-builds \
  "${previous_args[@]}" \
  --release "$TAG" \
  --source-revision "$SOURCE_SHA" \
  --base-url "$BASE_URL" \
  --for-release
```

If both registry URLs return a paired 404, record the release owner's explicit first-generation
decision. A network or partial response is an error, not proof that the registry is empty.

The output contains `catalog.json`, `index.json`, `provenance.json`, `checksums.json`, and one
`.tar.zst` file per catalog target. `checksums.json` covers the catalog, index, and provenance;
`index.json` covers every package archive's digest and size. Generate and validate one CycloneDX 1.5
SBOM per package using Syft 1.54.0 and the pinned CycloneDX CLI image used by the release workflow.
The component identity, version, SPDX license, asset name, and package type must come from the
official catalog:

```sh
test "$(syft version | awk '/Version:/ { print $2; exit }')" = "1.54.0"
mkdir -p "$OUT/sboms"
while IFS= read -r archive; do
  name="$(basename "$archive")"
  sbom="$OUT/sboms/${name}.cdx.json"
  syft scan "file:$archive" --source-name "$name" \
    -o "cyclonedx-json@1.5=$sbom"
  python3 - "$sbom" "$name" <<'PY'
import json
import sys
from pathlib import Path

sbom_path = Path(sys.argv[1])
asset_name = sys.argv[2]
catalog = json.loads(Path("plugins/manager/publication-catalog.json").read_text())
package = next(
    item for item in catalog["packages"]
    if asset_name.startswith(f"{item['packageId']}-{item['version']}-")
)
document = json.loads(sbom_path.read_text())
component = document.setdefault("metadata", {}).setdefault("component", {})
component.update({
    "type": "application",
    "name": package["packageId"],
    "version": package["version"],
    "licenses": [{"expression": package["license"]}],
})
component["properties"] = sorted(
    [*component.get("properties", []),
     {"name": "flektor.package.asset", "value": asset_name},
     {"name": "flektor.package.type", "value": package["type"]}],
    key=lambda item: (item["name"], item["value"]),
)
sbom_path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
PY
  docker run --rm --volume "$PWD:/workspace" --workdir /workspace \
    cyclonedx/cyclonedx-cli@sha256:252c2e26f468c25fea1e63ecde1bc3198ad6e9dbb57f5ed3236bddcb2281b3a7 validate \
    --input-file "/workspace/$sbom" --input-format json \
    --input-version v1_5 --fail-on-errors
done < <(find "$OUT/packages" -maxdepth 1 -type f -name '*.tar.zst' -print | sort)
test "$(find "$OUT/sboms" -maxdepth 1 -type f -name '*.cdx.json' | wc -l | tr -d ' ')" -eq 87
```

Before signing, compare the public key derived from the offline private key with the selected active
`releaseKeys` entry in `hosting/trust-roots/first-party.json`. Use the key ID certified in that
file. Sign the exact index bytes with Ed25519 and verify the detached signature against the same
certified public key:

```sh
PLUGIN_INDEX_SIGNING_KEY_FILE=/secure/offline/path/flektor-plugin-release.pem
PLUGIN_INDEX_KEY_ID="<certified-release-key-id>"
openssl pkey -in "$PLUGIN_INDEX_SIGNING_KEY_FILE" -pubout -outform DER \
  -out "$TMPDIR/flektor-plugin-index-public.der"
python3 - "$TMPDIR/flektor-plugin-index-public.der" "$PLUGIN_INDEX_KEY_ID" <<'PY'
import base64
import json
import sys
from pathlib import Path

actual = Path(sys.argv[1]).read_bytes()
bundle = json.loads(Path("hosting/trust-roots/first-party.json").read_text())
entry = next((key for key in bundle["releaseKeys"] if key["id"] == sys.argv[2]), None)
if entry is None or entry.get("status", "active") != "active":
    raise SystemExit("selected release key is not active in the checked-in trust bundle")
expected = bytes.fromhex("302a300506032b6570032100") + base64.b64decode(
    entry["publicKey"], validate=True
)
if actual != expected:
    raise SystemExit("offline private key does not match the selected certified release key")
PY
openssl pkey -in "$PLUGIN_INDEX_SIGNING_KEY_FILE" -pubout \
  -out "$TMPDIR/flektor-plugin-index-public.pem"
openssl pkeyutl -sign -rawin \
  -inkey "$PLUGIN_INDEX_SIGNING_KEY_FILE" \
  -in "$OUT/index.json" \
  -out "$OUT/index.json.sig"
openssl pkeyutl -verify -rawin -pubin \
  -inkey "$TMPDIR/flektor-plugin-index-public.pem" \
  -in "$OUT/index.json" \
  -sigfile "$OUT/index.json.sig"
```

Regenerate `SHA256SUMS` after signing so it includes `index.json.sig`, then verify the checksums:

```sh
python3 - "$OUT" <<'PY'
import hashlib
import sys
from pathlib import Path

root = Path(sys.argv[1])
files = sorted((root / "packages").glob("*.tar.zst")) + sorted((root / "sboms").glob("*.cdx.json")) + [
    root / "catalog.json", root / "index.json", root / "provenance.json",
    root / "checksums.json", root / "index.json.sig",
]
by_name = {path.name: path for path in files}
if len(by_name) != len(files) or any(not path.is_file() for path in files):
    raise SystemExit("publication files are missing or have duplicate asset names")
(root / "SHA256SUMS").write_text(
    "".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in files),
    encoding="utf-8",
)
for line in (root / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
    expected, name = line.split("  ", 1)
    actual = hashlib.sha256(by_name[name].read_bytes()).hexdigest()
    if actual != expected:
        raise SystemExit(f"checksum mismatch: {name}")
PY
```

For a standalone connector-only publication (not the 0.1.0 combined release), sign the connector-only release asset inventory with an active, root-certified production
release key. This inventory covers all package archives, SBOMs, the signed plugin index, provenance,
checksums, and the flat SHA-256 list. Its manifest and detached signature are excluded from the
inventory to avoid a recursive digest. The signature authenticates that exact inventory; verify it
with the certified trust bundle before upload:

```sh
RELEASE_ARTIFACT_SIGNING_KEY_FILE=/secure/offline/path/flektor-release.pem
RELEASE_KEY_ID="<certified-release-key-id>"
python3 scripts/internal/sign_release_artifacts.py sign \
  --root "$OUT" \
  --private-key "$RELEASE_ARTIFACT_SIGNING_KEY_FILE" \
  --key-id "$RELEASE_KEY_ID" \
  --trust-roots hosting/trust-roots/first-party.json
python3 scripts/internal/sign_release_artifacts.py verify \
  --root "$OUT" \
  --trust-roots hosting/trust-roots/first-party.json
```

Keep the release inventory signing key in the same approved offline custody as the plugin-index
signing key; the keys may be the same only if the certified key is authorized for both purposes.
This connector-only signed inventory binds source identity through `provenance.json`, but it does
not claim the full SDK release workflow's validation-run identity or whole-repository SBOM report.

The release publisher's package and index checks remain mandatory. Do not change the identity
comparison to accept a catalog/sidecar version mismatch.

## Publish an update of one provider

**Rehearsed locally only.** No independent update has been published. The complete catalog above stays the
normal path.

A provider can release a fix without a new build of the others. Raise the version in its Cargo manifest
and in the catalog, build its targets, and name it with `--update-package`:

```sh
python3.15 scripts/internal/publish_plugin_packages.py \
  --output "$OUT" \
  --archives-dir "$OUT/packages" \
  --builds-dir dist/plugin-builds \
  --previous-index target/previous-plugin-index/index.json \
  --update-package flektor-http \
  --release "$TAG" --source-revision "$SOURCE_SHA" --base-url "$BASE_URL" --for-release
```

A complete release also keeps the records of the earlier versions, so a project that names an exact
version still resolves.

The new index keeps every record of the previous one unchanged, including the older version of the same
provider, and adds the new version. The command refuses a version that is already published and any other
catalog change that was not named.

Sign the index, upload the new archives, and download all public archives into one directory. Check the
promotion before you replace the public index:

```sh
python3 scripts/internal/check_plugin_promotion.py --publication "$OUT" \
  --current-index target/current-plugin-index/index.json --assets target/public-plugin-assets
```

| Result | Meaning |
| --- | --- |
| `promote` | Every archive is public and matches. The prepared index follows the public one. |
| `already-public` | A repeated run. There is nothing to do. |
| Error | An archive is missing or changed, or another index was published first. Prepare it again. |

The check does not verify signatures. Verify the public index as described in this guide first, and allow
only one publication at a time: the check cannot lock the registry.

## Upload a standalone connector-only release with GitHub CLI

Do not use this section for 0.1.0; use the complete-release upload steps in
[the 0.1.0 manual release runbook](0.1.0-manual-runbook.md).

Before creating a release, confirm the tag exists at `SOURCE_SHA`, the tag has not already been
released, `gh auth status` shows the intended account, and immutable releases are enabled for the
repository. GitHub's immutable-release protection locks the tag and attached assets when a draft is
published; its recommended order is draft, attach all assets, then publish. See the [GitHub CLI
release command](https://cli.github.com/manual/gh_release_create) and [immutable release
documentation](https://docs.github.com/en/code-security/concepts/supply-chain-security/immutable-releases).
If the repository cannot apply that protection, stop instead of claiming the tag is immutable.

Create a draft with the already-pushed tag, upload the exact verified assets without `--clobber`,
and download them back while the draft is still private. Compare every downloaded byte and checksum
with the local candidate before publishing the draft.

```sh
shopt -s nullglob
assets=("$OUT"/packages/*.tar.zst "$OUT"/sboms/*.cdx.json \
  "$OUT"/catalog.json "$OUT"/index.json "$OUT"/index.json.sig \
  "$OUT"/provenance.json "$OUT"/checksums.json "$OUT"/SHA256SUMS \
  "$OUT"/release-artifacts.json "$OUT"/release-artifacts.json.sig)
test "${#assets[@]}" -eq 182

gh release create "$TAG" --repo flektor-io/flektor \
  --draft --verify-tag --title "Flektor connector packages $TAG" \
  --notes "First-party connector packages and signed registry index for $TAG."

gh release upload "$TAG" "${assets[@]}" --repo flektor-io/flektor

verify_dir="$(mktemp -d)"
gh release download "$TAG" --repo flektor-io/flektor --dir "$verify_dir"
for asset in "${assets[@]}"; do
  cmp -- "$asset" "$verify_dir/$(basename "$asset")"
done
```

`assets` contains 87 package archives, 87 SBOMs, six publication metadata files, and the two
root-certified release inventory files. Publish only after the downloaded draft assets all match.
Then mark it as the latest stable release and verify the release's immutable status:

```sh
gh release edit "$TAG" --repo flektor-io/flektor --draft=false --latest
gh release view "$TAG" --repo flektor-io/flektor --json tagName,isDraft,isImmutable,assets
test "$(gh release view "$TAG" --repo flektor-io/flektor --json isImmutable --jq .isImmutable)" = "true"
gh release verify "$TAG" --repo flektor-io/flektor
```

Never replace an asset on an existing release. If the tag or release already exists, stop and
compare its published state to the recorded checksums; corrections require a new package version
and tag.

## Verify public downloads

Download all assets anonymously over HTTPS. Verify the detached index signature with the
certified release public key, check `SHA256SUMS`, and compare every downloaded package digest and
byte count with the signed index before considering the publication complete.

```sh
curl --fail --location --silent --show-error \
  "https://github.com/flektor-io/flektor/releases/latest/download/index.json" \
  --output "$verify_dir/index.json"
curl --fail --location --silent --show-error \
  "https://github.com/flektor-io/flektor/releases/latest/download/index.json.sig" \
  --output "$verify_dir/index.json.sig"
openssl pkeyutl -verify -rawin -pubin \
  -inkey "$TMPDIR/flektor-plugin-index-public.pem" \
  -in "$verify_dir/index.json" -sigfile "$verify_dir/index.json.sig"
(cd "$verify_dir" && shasum -a 256 -c "$(cd "$OUT" && pwd)/SHA256SUMS")
python3 scripts/internal/sign_release_artifacts.py verify \
  --root "$verify_dir" \
  --trust-roots hosting/trust-roots/first-party.json
for asset in "${assets[@]}"; do
  if [[ "$(basename "$asset")" == "index.json" || "$(basename "$asset")" == "index.json.sig" ]]; then
    url="https://github.com/flektor-io/flektor/releases/latest/download/$(basename "$asset")"
  else
    url="$BASE_URL/$(basename "$asset")"
  fi
  curl --fail --location --silent --show-error "$url" \
    --output "$verify_dir/$(basename "$asset").public"
  cmp -- "$asset" "$verify_dir/$(basename "$asset").public"
  gh release verify-asset "$TAG" "$verify_dir/$(basename "$asset").public" \
    --repo flektor-io/flektor
done
```

The package URL for each `assetName` is
`https://github.com/flektor-io/flektor/releases/download/<tag>/<assetName>`. Preserve the release
tag, source SHA, index sequence, key ID, `provenance.json`, `checksums.json`, `SHA256SUMS`, exact
asset list, and verified download results as the manual release record. This connector-only path
does not touch npm.
