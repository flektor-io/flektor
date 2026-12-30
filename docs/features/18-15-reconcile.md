# Reconcile

## Summary

`flektor-reconcile` is an operational first-party connector. It implements
`FLEKTOR.RECONCILE:COMPARE` as an in-process deterministic comparison over inline JSON arrays,
JSON/JSONL artifacts, and inline payload references. It supports explicit duplicate-key policies
and numeric tolerances. The handler does not use an external capability; artifact reads and diff
promotion use the Host artifact service.

## Example

Compare two collections by the `id` key with the deterministic local handler:

```json
{
  "id": "compareBalances",
  "operation": "FLEKTOR.RECONCILE:COMPARE",
  "input": {
    "left": [{ "id": 1, "amount": 10.0 }],
    "right": [{ "id": 1, "amount": 10.0 }],
    "keys": ["id"]
  }
}
```

## Limits and behavior

The `options` object accepts `maxRows` per side (default 500,000; range 1–5,000,000),
`maxInputBytes` per side (default is the Host payload limit and cannot exceed it), and
`maxDiffBytes` (default 64 MiB; range 1 KiB–256 MiB). Exceeding the row or input-byte budget
returns `FLEKTOR.RECONCILE.TOO_MANY_ROWS` or `FLEKTOR.RECONCILE.TOO_LARGE`. Invalid limits return
`FLEKTOR.RECONCILE.INVALID_BUDGET`.

Artifact input is read in chunks and checked against its declared size and byte budget. JSONL rows
are parsed one line at a time; JSON arrays are buffered only within the byte limit and decoded with
a row-bounded parser. JSONL is the recommended format for large inputs. Inline rows are moved into
the handler, measured before comparison, and rejected before a result is produced when they exceed
either input budget. Cancellation is checked while reading and at least every 1,024 rows or keys
during comparison.

The diff remains inline through the shared 256 KiB payload threshold. Larger diffs are uploaded in
1 MiB chunks as Host artifacts. `maxDiffBytes` truncates the serialized diff and sets
`metrics.truncated`; it does not fail the comparison. Failed or cancelled uploads are aborted,
including when the Host drops a pending write future. Duplicate keys support `error`, `first`, and
`last`; numeric comparison rules support absolute and relative tolerances.

Without `rules`, the comparison only checks which keys exist on each side. Each rule names a `column`
and either `equals` or `tolerance`, for example `{"column": "amount", "equals": true}`. Another shape
fails the node with `FLEKTOR.RECONCILE.INVALID_RULE`.

The public `CAPABILITY` constant remains available for Rust API compatibility. The descriptor and
package manifest do not advertise it as an external requirement: the handler performs the
comparison locally and declares only deterministic execution.

## Sources and evidence

## First-party release package

The private package `flektor-connector-reconcile-provider` under
[`connectors/reconcile/provider`](../../connectors/reconcile/provider/Cargo.toml) wraps the
in-process connector in `flektor-reconcile-sidecar` for the first-release targets declared in
[the v1 publication catalog](../../plugins/manager/publication-catalog.json). The bounded compare
contract and handler remain in `flektor-connector-reconcile`; the wrapper owns only generic sidecar
startup and release metadata. The package matrix and release evidence are tracked in.
