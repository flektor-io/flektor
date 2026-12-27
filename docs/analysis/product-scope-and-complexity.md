# Product scope and maintenance choices (12, 22–24)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

Keep the embeddable graph engine, PostgreSQL recovery, both SDKs and Core connectors as the release focus. Pause expansion until a new user can run a candidate and an operator can prove recovery. Treat the configuration inventory as an engineering ledger.

## Scope and method

Python splitlines over git ls-files counted 832,774 lines in 1,567 Rust files including tests and vendor code, 92,885 in 326 scripts-tree files and 102 RFC-prefixed Markdown files under docs/RFC. git shortlog -sne HEAD returned one identity over eight commits in a non-shallow checkout. This says little about future staffing. The largest scripts file, `scripts/internal/configuration-inventory.json`, accounts for 20,103 lines (21.6%). ConvertFrom-Json counted 1,546 rows, 1,386 L0, 113 L1 and 47 L2. No maintainer-hour estimate.

### External reference points

Official documentation consulted 2026-12-26. These are design comparisons without benchmark or feature-parity claims.

| Product | Documented experience | Choice for Flektor |
|---|---|---|
| [Temporal](https://docs.temporal.io/workflow-execution/event) | Workflow Event History records progress and has size and count limits. | Show history budgets and rollover in the recovery tutorial. |
| [n8n](https://docs.n8n.io/workflows/components/nodes/) | Authors manipulate nodes on a canvas. | Shipping a visual editor would add interaction and support commitments. Keep Console outside 0.1.0. |
| [Windmill](https://www.windmill.dev/docs/flows/editor_components) | Its editor offers YAML editing and JSON or YAML export. | Invest in portable runnable YAML examples before a second authoring interface. |
| [Restate](https://docs.restate.dev/foundations/key-concepts) | Its journal records steps so retries can skip completed work. | Show exactly which Flektor effects require provider idempotency in a crash example. |

## What works well

[Feature 28](../features/28-limitations-and-absent-capabilities.md) distinguishes unsupported Wasm components, optional Code and incubating connectors. [STORAGE-04](../RFC/RFC-STORAGE-04-optional-capabilities.md) already distinguishes installed tables from connected operations, including visibility-dependent batch use. Do not market every storage module as a managed SDK feature.

`hosting/src/storage_postgres_implementation/options.rs:105`–114 defaults to synchronous commit on and a base module set. Lines 246–268 and 309–322 cover option ranges and paired TLS material. The configuration checker compares scanned source, registry metadata and prior rows (`scripts/internal/check_configuration_inventory.py:108`–121). The first inventory row is an internal component archive cap, while `sdk/metadata/inventory/host-options-inventory.json:441` begins 74 registry keys. The inventory size is not the public option count.

## Findings

### PROD-A01 Several requested limits can collapse to one effective budget

P2 · Confirmed · S · Preserve normalization semantics.

`engine/host-api/src/domain/workflow/limits.rs:277`–294 caps view by transport, state by view and each value by state. The test at 723–753 shows a 5,000-byte value budget becoming 1,000. Raising only the child can have no effect. Conversely event limits below the normalized view fail validation. Warning and pause defaults are 300,000 and 1,800,000 ms (22–24), and reversed or equal thresholds are invalid (269–275).

Publish a worked requested-versus-effective table beside the existing profiles. Show the controlling parent and leave detailed overrides available. Test the examples against the normalization cases and one rejected ordering before adding new presets.

### PROD-A02 Review dates are embedded in free prose

P3 · Confirmed · S · Internal tooling only.

`scripts/config/source-concentration.json:7` contains a future review date. `scripts/internal/check_source_concentration.py:51`–68 requires a nonempty reason and checks growth. A static file can pass after its scheduled review. The current 13 exceptions passed. No overdue review inferred.

Choose either growth-triggered review only or a machine-readable review date with a nonblocking report. Test one expired but unchanged entry. Avoid a second inventory or a blocking timer without an owner.

### Portfolio options

| Choice | Benefit | Cost or condition |
|---|---|---|
| Maintain Core and two SDKs | One shared recovery example and contract corpus | Fund Windows, Linux and live PostgreSQL evidence. |
| Freeze additional connectors and Console promotion | Protects time for the two Core connectors | Fewer integrations for early adopters. Continue compatibility maintenance for existing packages. |
| Separate optional delivery cadence | Reduces pressure to promote all 15 together | Requires independent version evidence. Keep one source repository. |
| Remove duplicate hand-maintained status statements | Less drift as illustrated by [API-A01](api-contracts-and-evolution.md) | Readers need links to the authoritative contract. Preserve runnable instructions. |

Keep contract comparisons and negative fixtures. Require measured time saved or defects found before adding another inventory. [CI-A01](ci-and-documentation-accuracy.md) gives measured workflow durations, not the marginal cost of governance. A short decision record is sufficient for reversible documentation changes. Reserve detailed RFC experiments for costly compatibility and ownership choices.

## Already decided or rejected

[ARCH-05](../RFC/RFC-ARCH-05-repository-boundaries.md) already settled repository separation. [SDK-13](../RFC/RFC-SDK-13-consumer-profiles.md) supplies validation, client, embedded and server profiles. Reuse those choices. No evidence justifies removing a connector solely from line counts.

## Open questions

Does the owner prefer to prioritize deployment reliability or broader connector promotion after the first release?
