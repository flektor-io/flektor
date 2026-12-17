# Plugin Registry Operations

This guide covers first-party index signing, trust-root rotation, emergency revocation, and local
trust-ledger recovery. The SDK fails closed when its embedded first-party trust bundle has no
active root or release key. The checked-in bundle is intentionally empty; no production key or
test-vector key is trusted by a release build. First-party publication remains blocked until
maintainers provision production keys and the protected environment.

## Key custody and release access

Keep the primary Ed25519 trust-root private key offline. It certifies the release signing key that
the protected `plugin-registry` environment exposes as `PLUGIN_INDEX_SIGNING_KEY`, encoded as a PEM
private key. The release key is rotated by issuing a new certificate with an offline root and
updating the protected secret. The `publish-plugins` job is the only workflow job that reads this
secret. Never add private keys to the repository, release artifacts, logs, or developer machines
used for routine publication.

Keep a separate backup trust-root key offline in the maintainers' approved cold-storage process.
Store both roots' public keys and the active release-key certificate in the SDK trust bundle before
publication. Record key generation, custodians, access events, and rotation approval in the
organization's key inventory. A key holder should not approve their own release access changes.

The versioned public bundle is
`hosting/trust-roots/first-party.json`. It contains Ed25519 public keys and root-signed
release-key certificates only. `TrustRoot::first_party_roots()` verifies each certificate before
admitting its signer. The release guard rejects IDs beginning with `test-only` and requires an
active root-certified release key. Root and release-key validity dates are enforced by the SDK.

## Provision production keys

Use OpenSSL 3 in the approved isolated environment. Keep the root private key offline; only the
release private key is placed in the protected GitHub environment.

```sh
openssl genpkey -algorithm Ed25519 -out first-party-root.pem
openssl pkey -in first-party-root.pem -pubout -out first-party-root.pub
openssl genpkey -algorithm Ed25519 -out plugin-release.pem
openssl pkey -in plugin-release.pem -pubout -out plugin-release.pub
```

Use the root ID and raw public key to add the production root to the currently empty
`first-party.json` bundle. Derive the base64 raw root key with:

```sh
python3 - first-party-root.pub <<'PY'
import base64
import subprocess
import sys

der = subprocess.check_output([
    "openssl", "pkey", "-pubin", "-in", sys.argv[1], "-outform", "DER"
])
print(base64.b64encode(der[-32:]).decode("ascii"))
PY
```

Keep the backup root's private key offline and add its public root entry as well. Certify the
release public key with the primary root; choose an expiry and output the public certificate to a
reviewed file:

```sh
python3 scripts/internal/certify_plugin_release_key.py \
  --root-id flektor-root-2026 \
  --key-id flektor-release-2026 \
  --root-private-key first-party-root.pem \
  --release-public-key plugin-release.pub \
  --not-after 2028-11-06T00:00:00Z \
  --output /tmp/flektor-release-key.json
```

Add that JSON object under `releaseKeys` in the trust bundle. Remove the test root, then run
`PATH="$(brew --prefix openssl@3)/bin:$PATH" python3 scripts/internal/publish_plugin_packages.py
--check --for-release`. Review and commit only public keys and the certificate. Upload the contents
of `plugin-release.pem` to the GitHub `plugin-registry` environment secret
`PLUGIN_INDEX_SIGNING_KEY`, require independent reviewers, and restrict that environment to the
release branch and tags. Delete routine local copies of the release private key after uploading it;
never upload either offline root key.

## Publication

The catalog and signed index are produced by `scripts/internal/publish_plugin_packages.py`. The
release workflow builds each catalogued provider on its declared runner, obtains package metadata
from the provider binary, packages the executable with `LICENSE` and `THIRD-PARTY-NOTICES.txt`,
and creates a CycloneDX 1.5 SBOM with the catalog's SPDX license. It issues and verifies GitHub
provenance and SBOM attestations for every package archive before release publication.

Before changing a Release, the job downloads the previous index and signature from the public
registry URL. Only paired HTTP 404 responses plus the explicit `bootstrap_plugin_registry=true`
dispatch input identify the first generation; the default is false. Network, HTTP, partial,
malformed, or oversized responses fail closed. The job verifies the previous index signature
against a key in the tagged first-party bundle and confirms that the protected Ed25519 signing key
matches an active, root-certified release key. Existing Release asset names are immutable: a retry keeps an existing asset
and the public download must compare byte-for-byte with the locally attested package. Only after
all public archive bytes match does the job build the next sequence, sign the exact index bytes,
and verify that signature against the certified release key. `VALIDATE` builds the versioned API
reference site once; `PUBLISH` combines that exact site artifact with the verified
`index.json` and signature under `plugin-registry/first-party/` and deploys both together. The
separate documentation workflow is preview-only and cannot replace the production Pages site. The
signed index uses the stable registry identity `official`; the URL directory remains an
implementation path. A failed publication or signature check does not deploy a new index.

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

Release validation adds `--for-release`; it fails while the test root remains in the bundle. A
test-repository rehearsal also needs a production root, protected GitHub environments, and explicit
release-owner authorization. The index identifies its registry, package namespaces and operator kinds, revoked roots, and any
`nextRoots` already trusted by that SDK. A root named in `nextRoots` must be active in the embedded
bundle. This lets an old signer announce a planned transition without granting trust to a key that
the SDK has not shipped.

## Four-step root rotation

1. Generate a new Ed25519 release key and certify its public key with an active offline root. Add
   the certificate to `releaseKeys` in a reviewed SDK release.
2. After that SDK version is available, continue signing indexes with the old release key and
   include the new key ID in `nextRoots` (`--next-root <root-id>`). Wait until every index signed by
   the old key has expired. Published indexes expire after 30 days; do not shorten the overlap below
   the maximum expiry of any index still in circulation.
3. Update the protected environment secret to the new release private key. The release job verifies
   its certificate against the active embedded root before upload.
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
