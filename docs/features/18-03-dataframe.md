<a id="conector-dataframe"></a>
# DataFrame connector

<a id="summary"></a>
## Summary

`flektor-dataframe` is a private official connector that exposes `FLEKTOR.DATA:FRAME`. The
opt-in Rust SDK `dataframe` feature enables the provider-owned Polars engine for bounded CSV and
Parquet inputs and outputs. Polars is pinned to 0.55.2 with CSV, lazy, Parquet, and streaming
support; the feature remains disabled by default.

The engine reads inline bytes or an artifact supplied through `StreamingArtifactStore`. It does
not open network connections, filesystem paths, or user code. Every successful execution writes a
new artifact and returns its digest, row and column counts, schema and plan fingerprints, and
`engineVersion`.

<a id="usage-example"></a>
## Usage example

This inline CSV plan filters and selects declared columns, then writes a canonical CSV artifact:

```json
{
  "source": {
    "type": "inline",
    "format": "csv",
    "payload": { "kind": "inline", "value": "id,value\n1,book\n2,pen\n" },
    "csvOptions": {
      "delimiter": ",",
      "quote": "\"",
      "hasHeader": true,
      "schema": [
        { "name": "id", "dataType": "i64" },
        { "name": "value", "dataType": "string" }
      ],
      "nullValues": [""],
      "maxFieldBytes": 64,
      "maxRowBytes": 128
    }
  },
  "output": { "format": "csv" },
  "transformations": [
    {
      "type": "filter",
      "predicate": {
        "type": "compare",
        "column": "id",
        "operator": "gte",
        "value": 2
      }
    },
    { "type": "select", "columns": ["id", "value"] }
  ],
  "limits": { "maxRows": 1000 },
  "onLimit": "error"
}
```

CSV requires an explicit one-byte ASCII delimiter, optional one-byte ASCII quote character,
`hasHeader: true`, a unique schema, null values, and positive field and record byte limits. Its
declared schema types are `string`, `bool`, `i64`, `u64`, `f64`, and `decimal`. A decimal column must
declare `precision` from 1 to 38 and `scale` from 0 through its precision; CSV values are parsed as
fixed-point decimals, without passing through binary floating point. Other column types reject
`precision` and `scale`. Parquet
does not accept `csvOptions`. Both input and output format are explicit; file names and MIME
types are not used to infer formats.

Inline payloads are limited to 256 KiB by request validation. Larger inputs must be supplied as
artifacts; artifact reads are bounded by the configured input limit and the shared 64 MiB provider
ceiling.

### Version-pinned asset sources

An asset source uses the shared Host `ResourceResolver` key `asset:<id>:<version>` and pins the
descriptor digest:

```json
{
  "source": {
    "type": "asset",
    "asset": {
      "id": "orders",
      "version": 3,
      "digest": "sha256:<64 lowercase hexadecimal characters>"
    }
  },
  "output": { "format": "csv" },
  "transformations": []
}
```

The resolver returns `{ "digest": "sha256:…", "payload": {…} }`. The pinned digest and the
resolver digest must both equal the canonical digest of the payload. That payload declares `format`,
`payload` (an inline or artifact `PayloadRef`), and, for CSV, `csvOptions`. Artifact bytes are checked
against the nested payload digest when read. The source descriptor is limited to 4 MiB. Missing,
invalid, and mismatched assets return `FLEKTOR.DATAFRAME.ASSET_NOT_FOUND`,
`FLEKTOR.DATAFRAME.ASSET_INVALID`, and `FLEKTOR.DATAFRAME.ASSET_DIGEST_MISMATCH` with fixed
messages. `planFingerprint` includes the verified asset digest as well as the data digest.

<a id="transforms-limits-and-receipt"></a>
## Transformations, limits, and receipt

The versioned closed transform set is `select`, `rename`, `cast`, `filter` with comparison
and conjunction predicates, `sort`, `group_by` with `count`, `sum`, `min`,
`max`, and `mean`, `limit`, `drop_nulls`, and `distinct`. Free expressions, UDFs,
unknown transforms, and unknown casts fail closed before source reads. Column names are checked
against the schema after each transform. Group results sort by key.

The `limits` object accepts `maxRows`, `maxColumns`, `maxBytes`, `maxInputBytes`,
`maxMemoryBytes`, `maxArtifactBytes`, and `maxThreads`. Rows are capped at 100,000,
columns at 1,024, and input and output bytes at the shared 64 MiB data-provider ceiling. The
effective memory limit cannot exceed the Host invocation memory grant. Metadata, CSV record
preflight, and estimated output and materialization sizes are checked before Polars collects the
frame; output bytes are bounded again while encoded and uploaded. Limits always fail with
`DATA_LIMIT_EXCEEDED`; `onLimit` accepts only `error`.

Artifact reads and result uploads observe cancellation and deadlines; a failed or cancelled upload
aborts its partial artifact. Polars executes on a blocking worker with the streaming engine and a
bounded batch sink. Encoded output crosses a bounded channel directly into the Host artifact store;
`BoundedResult` checks the byte ceiling before each part is written, while the provider checks row
count, memory budget, cancellation, and deadline at each emitted batch. A cancellation or limit
stops upstream batch production and prevents creation of the result artifact. A global sort, group,
or other operator may need to finish its current internal work before yielding the next batch, so
the checkpoint cannot preempt work inside Polars between emitted batches.

The Polars thread pool is process-wide. `limits.maxThreads`, when supplied, must equal the detected
pool width and cannot exceed 256; set `POLARS_MAX_THREADS` before process startup to lower the
pool for the Host. The Host startup ceiling is `connectors.flektor-dataframe.maxThreads` (default
256, range 1–256). If that ceiling is lower than 256, the Host requires every DataFrame plan to
declare `limits.maxThreads` at or below it. The provider then requires that value to equal the
initialized process pool. The Host key does not resize Polars at invocation time. A process
reporting a pool larger than the effective plan ceiling fails closed.

The receipt includes `artifact`, `rowCount`, `columnCount`, `columns`, `byteCount`,
`digest`, `engineVersion`, `planFingerprint`, and `schemaFingerprint`. Same input,
plan, and engine version produce byte-identical CSV or Parquet artifacts in the supported fixture
suite. Parquet output uses Snappy, 8,192-row groups, and a 64 KiB data page. CSV uses comma,
double-quote escaping, necessary quoting, and LF record endings.

<a id="errors-and-compatibility"></a>
## Errors and compatibility

The descriptor schema is version 5. Existing inline and artifact source forms remain valid. Unknown
formats and unsupported plans return
`DATA_UNSUPPORTED`; invalid CSV reports its record and byte offset without echoing content;
artifact integrity conflicts return `DATA_CONFLICT`; pinned source assets use the stable errors
listed above. Cancellation, deadline, and limits retain the shared `DATA_CANCELLED`, `DATA_TIMEOUT`,
and `DATA_LIMIT_EXCEEDED` classifications.
The output remains metadata-only and references an artifact rather than embedding a full frame.

The connector and provider are private and unpublished. `dataframe` stays opt-in and Polars is
absent from the SDK no-default build. The provider without that feature retains the neutral
capability-forwarding route. See the
[compatibility guide](24-versioning-compatibility-and-contracts.md#review-requirements) for the feature
boundary and the descriptor's versioned config and receipt.

<a id="evidence-and-sources"></a>
## Evidence and sources

The Polars 0.55.2 build and linked executable measurements, including the local compatibility
patches and passing dependency-policy gate, are recorded in
The current Polars version and dependency policy are declared in the connector manifest and
checked by the dependency suite.

## First-party release package

The private Cargo package `flektor-connector-dataframe-provider` builds `flektor-dataframe-sidecar` for the targets declared for this package in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The release build uses `dataframe`. Its `--flektor-package-metadata` mode supplies the provider-owned manifest for packaging and does not change normal sidecar execution. The package matrix and release evidence are tracked in.
