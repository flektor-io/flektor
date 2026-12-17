# Measurement: PERF-19 WP3 digest cost and WP6 redaction key lookup

**Status:** Diagnostic microbenchmarks. WP3 shows a material per-call digest cost on large decision
tables and stays gated on the owner decision recorded in PERF-06 exclusion 5. WP6 redaction shows no
material cost with the default sensitive-name set, so no change is made. These are isolated
measurements, not a workflow cell, and make no throughput claim.

## Source and environment

- Source commit: `577228d140d7fdab1e62b991cceff435bf164bc0` (the checkout was modified only by an
  unrelated hosting change; neither probe touches it)
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`, release profile, native `aarch64-apple-darwin`
- Host: Apple M5 Pro, one thread, no other benchmark running

## WP3: `canonical_request_digest` on decision table assets

The probe calls the real `canonical_request_digest` (clone, canonicalize, serialize, SHA-256) on a
synthetic first-hit table. Each rule has a `when` object with three conditions and a three-field
`then`. The probe was a temporary example and was not committed.

| Rules | JSON bytes | Digest per call |
|---:|---:|---:|
| 100 | 16,099 | 109.9 µs |
| 10,000 | 1,666,699 | 12,929.1 µs |

Reading: the cost is linear in asset size (about 7.8 ns per byte). At 100 rules it is below the
0.71 ms B39 decision table p50. At 10,000 rules it is 12.9 ms per call before any rule evaluates,
which is material for workloads with large tables. The two options in PERF-19 WP3 still require the
owner decision, because PERF-06 exclusion 5 chose per-call verification.

## WP6: sensitive-key lookup in `is_sensitive_key`

The probe replicates the function (`engine/runtime/src/policy/redaction.rs`) beside the proposed
lowercase-then-lookup variant, over eight camelCase keys. It is an isolated replica, not the crate.

| Sensitive names | Current scan | Lowercase lookup |
|---:|---:|---:|
| 13 (defaults) | 18.1 ns per key | 30.6 ns per key |
| 63 | 56.3 ns per key | 30.0 ns per key |
| 263 | 217.8 ns per key | 30.5 ns per key |

Reading: with the default 13 names the proposed variant is slower because it allocates. It wins from
about 60 names. The current scan costs 18 ns per camelCase key, which is not material against
per-activation costs of milliseconds. No change is made. Revisit only for workflows that declare
dozens of sensitive names.

## Limits

- Single thread, native macOS; no contention or cache pressure from a loaded Host.
- WP3 uses a synthetic table shape; real tables with longer expressions digest proportionally to
  their serialized size.
- The WP6 replica omits the surrounding `redact_value` traversal.
