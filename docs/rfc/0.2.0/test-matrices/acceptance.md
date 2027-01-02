# Acceptance protocol for 0.2.0

[Plan](../../implementation-0.2.0.md) · [Case manifest](cases.json) · [Review record](cross-layer.md#review-record)

12B installs the following convention. Each work order owns a test named rfc020_ID with
the lowercase ID, for example rfc020_14a. Implement it in the owner suite. Add cross-language
consumers when a shared route changes. Use the cases object for predecessor IDs, the first file
to inspect, the injected failure and the exact required observation. Treat a correction already
present in the baseline as a regression test. Never emit a synthetic pass from the manifest.

Use the shared vectors verbatim for both languages. A vector is a test harness input, not a
serialized wire request. Map fixture IDs to real scoped IDs. Normalize only volatile IDs and
timestamps in comparisons. The registry truth table assumes a matching payload and prior consent.
Independently deny changed digest, expired proof, missing grant and unsupported platform.
For typed null use a nullable codec. Check output presence before conversion. Deadline booleans
mean due for expiry on an awaiting task. Test both winner orders against the same clock.

| IDs | Required runner and evidence beyond parent check |
| --- | --- |
| 12A | Compare old and current manifests with a removed member. |
| 12B | Run the compiler-backed entrypoint inventory, all nine Archive operations through Rust and TypeScript session clients, and an equal-row-count mutation that removes the installed TypeScript session consumer. |
| 13 | Compile the matched configuration documents in both SDKs and run all invalid composition rows. |
| 14A | Use an observable follower-attachment barrier and fake timers; cover independent 1–30,000 ms waiter deadlines, the fixed generation ceiling, cancellation, late ignored-abort completion, distinct scopes, rejection/recovery, scoped close and listener cleanup without wall-clock sleeps. |
| 14–16 | Execute loader, control and read vectors. Use a real proxy for 15C and real object storage for 16C. |
| 17 | Replay every expression and operation applicable to the kernel in native and packaged Wasm. |
| 18–19 | Record frame order with real loopback and replay the durable cuts on both authorities. |
| 20–22 | Provision two scoped clients, copy the old database, run scope and deadline vectors and verify receipts after restart. |
| 23–25 | Exercise every matching administrative, infrastructure and connector row with allowed and denied credentials. |
| 26–27 | Run the category and typed vectors, unknown tuple tests, malformed outputs and negative compilation fixtures. |
| 28 | Use fixed counts in RFC 0028. Exclude prolonged load. |
| 30 | Apply the registry truth table and all target rows. Capture provenance, owner validation and independent destination observations. |
| 29 | Check all predecessor evidence, install candidates and exercise rollback against archived inputs. |

## Executable consistency check

Run from the repository root. This verifies work order coverage, not product behavior.

```sh
python3 - <<'PY'
import json
from pathlib import Path
root = Path("docs/rfc/0.2.0")
data = json.loads((root / "test-matrices/cases.json").read_text())
cases = data["cases"]
assert set(cases) == {p.stem for p in (root / "pull-requests").glob("[0-9]*.md")}
seen = {}
for key, row in cases.items():
    assert Path(row["owner"]).exists() and row["inject"] and row["assertion"]
    deps = set(row["requires"])
    assert deps <= seen.keys()
    seen[key] = deps.union(*(seen[item] for item in deps))
assert seen["29B"] == set(cases) - {"29B"}
assert len(cases) == 64
print("64 work orders verified")
PY
```

## Product verification

Use the parent command first and then the applicable named suite. Replace the example IDs
and packages with the owning work order. Register new test modules before applying filters.

```sh
cargo test --locked -p flektor-sdk --all-features rfc020_27a -- --nocapture
(cd sdk/typescript && bun test packages/sdk/src -t rfc020_14a)
PYTHONPATH=scripts/internal python3 -m unittest discover -s scripts/tests -k rfc020_30a
```

Require a nonzero executed count and assertions of the injected fault. Record executed,
ignored, skipped, environment, source identity, observed effect count and teardown for each
runner. A source-only run cannot certify a published package. Require the same candidate
identity across all release checks. If blocked, leave the row pending and continue independent
orders. Reject a release on any incomplete required row, unverified trust assertion or
non-recoverable migration. Never automatically merge, sign production payloads or publish.
