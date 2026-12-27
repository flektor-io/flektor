# Plugin Registry Operations

This guide covers first-party index signing, trust-root rotation, emergency revocation, and local
trust-ledger recovery. The SDK fails closed when its embedded first-party trust bundle has no
active root or release key. The checked-in bundle contains active primary and recovery roots and an
active root-certified release key; no private key is embedded. The manual publication procedure
uses the matching private key from owner-controlled offline storage. The automated release workflow
can provide that key through its repository secret.

## Key custody and release access

Keep the primary Ed25519 trust-root private key offline. It certifies the release signing key that
the `publish-plugins` job receives through the repository Actions secret
`PLUGIN_INDEX_SIGNING_KEY`, encoded as a PEM private key. The release key is rotated by issuing a
new certificate with an offline root and updating the secret. The `publish-plugins` job is the only
workflow job that reads this secret. On GitHub Free, private repositories cannot use environment
secrets or required-reviewer rules; the repository secret enables publication, while the explicit
manual release dispatch and tag/validation checks control when the signing job can run. Never add
private keys to the repository, release artifacts, or logs.

Keep a separate backup trust-root key offline in the maintainers' approved cold-storage process.
Store both roots' public keys and the active release-key certificate in the SDK trust bundle before
publication. Record key generation, custodians, access events, and rotation approval in the
organization's key inventory. A key holder should not approve their own release access changes.

The versioned public bundle is
`hosting/trust-roots/first-party.json`. It contains Ed25519 public keys and root-signed
release-key certificates only. `TrustRoot::first_party_roots()` verifies each certificate before
admitting its signer. The release guard rejects IDs beginning with `test-only` and requires an
active root-certified release key. Root and release-key validity dates are enforced by the SDK.

## Initial trust-root provisioning (once)

Run this bootstrap once on a trusted machine with OpenSSL 3. Install Homebrew OpenSSL while online,
then disconnect before generating the root keys. On macOS, Homebrew's OpenSSL is `keg-only`, so put
it first in `PATH`; keep that shell open so the certificate and validation tools use the same
binary. Keep both root private keys in encrypted offline storage; only the delegated release
private key is uploaded to GitHub.

```sh
brew install openssl@3
export PATH="$(brew --prefix openssl@3)/bin:$PATH"
command -v openssl
openssl version

TRUST_DIR="$HOME/flektor-trust-roots-2026"
mkdir -p "$TRUST_DIR"
chmod 700 "$TRUST_DIR"
umask 077

openssl genpkey -algorithm Ed25519 -out "$TRUST_DIR/flektor-root-private.pem"
openssl pkey -in "$TRUST_DIR/flektor-root-private.pem" -pubout \
  -out "$TRUST_DIR/flektor-root-public.pem"
openssl genpkey -algorithm Ed25519 -out "$TRUST_DIR/flektor-recovery-root-private.pem"
openssl pkey -in "$TRUST_DIR/flektor-recovery-root-private.pem" -pubout \
  -out "$TRUST_DIR/flektor-recovery-root-public.pem"
openssl genpkey -algorithm Ed25519 -out "$TRUST_DIR/flektor-release-private.pem"
openssl pkey -in "$TRUST_DIR/flektor-release-private.pem" -pubout \
  -out "$TRUST_DIR/flektor-release-public.pem"
```

Use stable IDs and certify the delegated release public key with the primary root. Choose a future
UTC expiry; this example matches the current certificate's 2028-12-17 expiry.

```sh
python3.14 scripts/internal/certify_plugin_release_key.py \
  --root-id flektor-root-2026 \
  --key-id flektor-release-2026 \
  --root-private-key "$TRUST_DIR/flektor-root-private.pem" \
  --release-public-key "$TRUST_DIR/flektor-release-public.pem" \
  --not-after 2028-12-17T00:00:00Z \
  --output "$TRUST_DIR/flektor-release-key.json"
```

Build the public bundle from the two raw 32-byte Ed25519 public keys and the signed certificate.
Run this from the repository root. It writes no private key to the repository:

```sh
python3.14 - \
  "$TRUST_DIR/flektor-root-public.pem" \
  "$TRUST_DIR/flektor-recovery-root-public.pem" \
  "$TRUST_DIR/flektor-release-key.json" <<'PY'
import base64
import json
import subprocess
import sys
from pathlib import Path

def raw_ed25519_public_key(path):
    der = subprocess.check_output([
        "openssl", "pkey", "-pubin", "-in", path, "-outform", "DER"
    ])
    if len(der) != 44 or der[:12].hex() != "302a300506032b6570032100":
        raise SystemExit(f"invalid Ed25519 public key: {path}")
    return base64.b64encode(der[-32:]).decode("ascii")

bundle = {
    "roots": [
        {
            "id": "flektor-root-2026",
            "publicKey": raw_ed25519_public_key(sys.argv[1]),
            "status": "active",
            "notAfter": None,
        },
        {
            "id": "flektor-recovery-root-2026",
            "publicKey": raw_ed25519_public_key(sys.argv[2]),
            "status": "active",
            "notAfter": None,
        },
    ],
    "releaseKeys": [json.loads(Path(sys.argv[3]).read_text(encoding="utf-8"))],
}
Path("hosting/trust-roots/first-party.json").write_text(
    json.dumps(bundle, indent=2) + "\n", encoding="utf-8"
)
PY
```

Validate the bundle before committing it:

```sh
PATH="$(brew --prefix openssl@3)/bin:$PATH" \
python3.14 scripts/internal/publish_plugin_packages.py --check --for-release
```

After review, commit only `first-party.json`. Transfer only the delegated release PEM to the
connected release workstation using encrypted media, then set the repository secrets (the same
delegated key may serve both signing roles):

```sh
gh secret set PLUGIN_INDEX_SIGNING_KEY --repo flektor-io/flektor \
  < "$TRUST_DIR/flektor-release-private.pem"
gh secret set RELEASE_ARTIFACT_SIGNING_KEY --repo flektor-io/flektor \
  < "$TRUST_DIR/flektor-release-private.pem"
gh secret list --repo flektor-io/flektor
```

Never upload either offline root key. On GitHub Free with a private repository, required reviewers
and Environment secrets are unavailable. The release owner must manually review the tag and
successful `VALIDATE` run before starting `PUBLISH`.

## Per-release trust checklist

Do not regenerate the primary or recovery roots for each release. As long as the delegated release
key is active, unexpired, and not revoked, reuse it. For every signed release, run:

```sh
PATH="$(brew --prefix openssl@3)/bin:$PATH" \
  python3.14 scripts/internal/publish_plugin_packages.py --check --for-release
```

Confirm the public bundle is in the tagged commit, and confirm `PLUGIN_INDEX_SIGNING_KEY` and
`RELEASE_ARTIFACT_SIGNING_KEY` exist with `gh secret list --repo flektor-io/flektor`. This lists
secret names only; GitHub does not reveal their values.

Rotate the delegated key before expiry or after suspected compromise: generate a new release-key
pair, certify its public key with the offline primary root using
`scripts/internal/certify_plugin_release_key.py`, replace its certificate in the public bundle,
validate and commit the bundle, then update the two repository secrets. Root rotation is a separate
SDK release because installed SDKs trust only the public roots embedded in their version.

## Publication

The catalog and signed index are produced by `scripts/internal/publish_plugin_packages.py`. The
release workflow builds each catalogued provider on its declared runner, obtains package metadata
from the provider binary, packages the executable with `LICENSE` and `THIRD-PARTY-NOTICES.txt`,
and creates a CycloneDX 1.5 SBOM with the catalog's SPDX license. SBOMs and package digests for
every archive are included in the root-certified signed release inventory. That inventory also
includes the validation run's tag, source commit, and run identity. The package registry index is
then signed with a delegated key certified by the same public bundle.

Before changing a Release, the job downloads the previous index and signature from the public
registry URL. Only paired HTTP 404 responses plus the explicit `bootstrap_plugin_registry=true`
dispatch input identify the first generation; the default is false. Network, HTTP, partial,
malformed, or oversized responses fail closed. The job verifies the previous index signature
against a key in the tagged first-party bundle and confirms that the repository-scoped Ed25519
signing key matches an active, root-certified release key. Existing Release asset names are
immutable: a retry keeps an existing asset
and the public download must compare byte-for-byte with the locally verified package. Only after
all public archive bytes match does the job build the next sequence, sign the exact index bytes,
and verify that signature against the certified release key. `VALIDATE` builds the versioned API
reference site once; `PUBLISH` combines that exact site artifact with the verified
`index.json` and signature under `plugin-registry/first-party/` and deploys both together. The
manual connector procedure instead packages CycloneDX SBOMs and a root-certified signed asset
inventory with the signed index pair, catalog, provenance, checksums, and connector packages in one
GitHub Release. That connector-only inventory binds source provenance and exact files, but does not
claim the full SDK release workflow's validation-run identity or whole-repository SBOM report.
`flektorctl` reads the Pages index first and uses the latest release's index if the Pages pair is
missing, expired, or older than the accepted sequence. An invalid signature, another registry
identity, or different bytes for an accepted sequence stops the command; it does not try the next
source. The release job reads both copies, keeps the higher sequence, and stops if they disagree. The
separate documentation workflow is preview-only and cannot replace the
production Pages site.

A Pages deployment replaces the complete site. Each deployment must hold the `github-pages` lock and
use `scripts/internal/compose_pages_site.py`. After the job has the lock, it reads the public index again.
The tool keeps the verified pair with the highest sequence and stops on a missing file, an invalid
signature, two different indexes with one sequence, or a broken local link. To renew only the index,
download `flektor-docs.tar.gz` and `site.json` from the site and pass their directory with
`--published-docs`. The archive is also the offline copy of the documentation.

The signed index uses the stable registry identity `official`; the URL
directory remains an implementation path. A failed publication or signature check does not publish
the new index.

The catalog currently publishes operational HTTP and S3 sidecars for the six targets in
`plugins/manager/publication-catalog.json`. It rejects undeclared or duplicate package variants,
incomplete dependencies, overlapping native/portable variants, non-HTTPS URLs, and packages that
exceed the installer's archive limit: 64 MiB compressed, 256 MiB of regular-file contents, 256
regular files, 512 raw tar entries, and 1 MiB of GNU/PAX metadata total (16 KiB per metadata entry).
The decompressed tar stream is capped at 270,009,344 bytes. Each artifact pins its profile, mode,
executable digest, descriptor digest, permissions, capabilities, size, and allowed mirrors in the
signed index.

Run the catalog check and its tests before changing publication metadata:

```sh
python3 scripts/internal/publish_plugin_packages.py --check
python3 scripts/tests/test_publish_plugin_packages.py
python3 scripts/tests/test_package_native_hosts.py
```

Release validation adds `--for-release` and requires an active production root plus an active,
root-certified release key. It rejects test-only IDs, expired or revoked keys, and invalid
certificates. A test-repository rehearsal also needs the production bundle, repository Actions
secrets, and explicit release-owner authorization. The index identifies its registry, package
namespaces and operator kinds, revoked roots, and any
`nextRoots` already trusted by that SDK. A root named in `nextRoots` must be active in the embedded
bundle. This lets an old signer announce a planned transition without granting trust to a key that
the SDK has not shipped.

## Renew the index without a release

The index expires 30 days after its generation. Renew it every 14 days. A renewal copies every package
record, archive URL, digest, and revocation. It compiles nothing and needs no product tag.

1. Read the public state. The command checks the signature and exits with status 1 when seven days or
   less remain. It uses no credentials:

   ```sh
   python3 scripts/internal/renew_plugin_index.py status
   ```

2. Download the public pair with `scripts/internal/fetch_plugin_registry.py`, and prepare the next
   generation. Give the sequence and the SHA-256 that you recorded after the last publication. An
   older sequence, or other bytes for the same sequence, stops the command:

   ```sh
   python3 scripts/internal/renew_plugin_index.py prepare --current current \
     --floor-sequence <sequence> --floor-sha256 <digest> --output next
   ```

3. Sign the exact bytes of `next/index.json` with the delegated release key, in the protected
   environment.
4. Hold the `github-pages` lock. Read the public pair again and run
   `scripts/internal/check_plugin_promotion.py`. If another index was published, prepare the renewal
   again. Then compose the site with `--published-docs` and deploy it.
5. Read the public pair anonymously. Record the new sequence and digest as the next floor.

If the index has expired, use the same steps: the signed history permits a higher generation. Never
restart at sequence one and never extend the expiry of a published index. No workflow runs these steps
or checks the date on a schedule.

## Four-step root rotation

1. Generate a new Ed25519 release key and certify its public key with an active offline root. Add
   the certificate to `releaseKeys` in a reviewed SDK release.
2. After that SDK version is available, continue signing indexes with the old release key and
   include the new key ID in `nextRoots` (`--next-root <root-id>`). Wait until every index signed by
   the old key has expired. Published indexes expire after 30 days; do not shorten the overlap below
   the maximum expiry of any index still in circulation.
3. Update the `PLUGIN_INDEX_SIGNING_KEY` repository secret to the new release private key. The
   release job verifies its certificate against the active embedded root before upload.
4. In a later SDK release, remove the old release certificate or publish a higher-sequence index
   signed by the new key that lists the old key ID in `revokedRoots`. Keep the offline root available
   in the bundle.

Do not publish an index that lists its signing root in `revokedRoots`. An index signed by a
revoked or expired root is rejected. Root expiry is determined by the SDK's embedded `notAfter`
value; it does not extend the signed index's own `expiresAt`.

## Emergency revocation

If a signing key may be compromised, stop routine publication and use a different active root. Sign
an index for the affected registry with a sequence greater than its last accepted sequence, add the
compromised root ID to `revokedRoots`, verify the detached signature, and publish it through the
protected release job. Each verifier persists the revocation in its trust ledger before returning
the index as verified. After restart, signatures from that root remain rejected even if the root is
still present in the embedded SDK bundle.

Ship an SDK update that removes the compromised key after revocation has propagated. If no trusted
signing key remains, pause publication and ship a reviewed SDK trust-bundle update through the normal
release process; do not bypass the signature guard or install a replacement key from an index that
cannot be authenticated.

## Ledger backup and recovery

The local ledger is a versioned JSON document containing the highest accepted sequence per
registry and the set of revoked root IDs. Keep an access-controlled backup with the operator's
plugin installation state. The loader migrates the previous flat sequence map to the versioned
format. Writes use a synchronized temporary file, atomic rename, and directory synchronization on
platforms that support it.

When restoring a damaged ledger, use the latest known-good backup and compare its sequence with
the highest sequence recorded by the registry operator. Restore the monotonic floor with
`PluginTrustStore::restore_accepted_sequence` before accepting another index. Never restore a lower
sequence merely to replay an old index. If the last accepted sequence or revocation state cannot be
established, keep installation disabled until an operator can reconstruct the state from trusted
publication records.

If the primary private key is lost, stop releases and rotate to the offline backup only after
reviewers verify its public root is active in the distributed SDK bundle. If the key is suspected
compromised, follow emergency revocation instead of treating loss recovery as a routine key swap.
