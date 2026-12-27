# RFC REL-10 · Use approved mirrors without changing trust

**Partially implemented · P1 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

The [CLI](../../apps/cli/src/commands/components.rs) supports registry sources and artifact mirrors. The [Host](../../hosting/src/plugin_manager/manager.rs) validates HTTPS URLs. A VPN may deny GitHub and its asset redirect hosts separately. A mirror must preserve the identity used by existing project locks.

## Starting point

- **First task** — Simulate blocked GitHub and a stale replica.
- **Required inputs** — [REL-04](RFC-REL-04-public-distribution.md), [REL-06](RFC-REL-06-registry-renewal.md), [REL-09](RFC-REL-09-offline.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Document three routes in order of organizational policy. Use public versioned assets for personal installations, an approved existing replica when available and the prepared offline route when all origins are blocked. Do not automatically contact a forbidden public endpoint after an internal failure.
2. Verify Bun and npm package-manager access independently of plugin downloads. Distinguish registry discovery from package transfer. Replicate exact signed index bytes and detached signatures as a pair. For a transparent replica preserve registry ID, trusted roots, signed archive URL, size and digest. Use signed mirror entries or an approved transport mapping without editing the authenticated payload.
3. If an enterprise curates and signs different contents, assign a distinct registry identity, explicit keys, fresh locks and consent. Never silently grant official status to an internal signing key.
4. Apply the existing HTTPS, redirect, size and URL-count checks on every hop. Bound attempts and total time. Retry availability failures only at policy-approved sources. Stop and report integrity failures. Keep the highest observed sequence and known revocations across sources.
5. Audit the release-side [previous-generation reader](../../scripts/internal/fetch_plugin_registry.py) alongside the client. A stale replica cannot become authoritative for signing. Never interpret blocked public access as initial bootstrap.

## Acceptance and evidence

Exercise blocked GitHub, allowed GitHub but denied asset CDN, stale generation, mixed signatures, unexpected redirects, wrong hashes, no external fallback and a healthy alternate. Log endpoint class and failure category without exposing credentials. Test a network with no replica using the offline path.

## Failure and recovery

Disable a bad mapping and keep the last verified cache under the existing trust rules. A custom domain, R2 or a paid repository manager is outside the initial budget. Evaluate only after separate cost approval.

## Implementation record (December 2026)

| Criterion | Evidence |
| --- | --- |
| HTTPS and no credentials in a source | `registry_sources_require_https_without_credentials_or_query_data`, `index_rejects_http_artifact_and_mirror_urls` |
| Unexpected redirect | `local_fixture_download_rejects_an_unapproved_redirect_before_connecting` |
| Size and time limits | `local_fixture_download_rejects_content_larger_than_its_signed_limit`, `local_fixture_download_enforces_the_request_timeout` |
| Stale source, then a healthy one; stop on an integrity failure | `index_selection_skips_stale_sources_and_stops_on_integrity_failures` |
| Another registry identity | `index_signed_for_another_registry_is_rejected_even_with_a_valid_signature` |
| Highest sequence and revocations persist | `revoked_roots_in_a_valid_index_persist_and_survive_a_restart` |
| Blocked public access is not a first generation | `test_fetch_plugin_registry` |

### Not covered

- An internal registry for Bun or npm, and a network that permits GitHub but blocks its download host.
- A policy that forbids any public fallback. A project names its own sources, but no test records that a failed
  internal source causes zero public requests.
- A guide that orders the three routes for an organization.
