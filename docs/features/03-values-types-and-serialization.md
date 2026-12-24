<a id="valores-tipos-y-serialización"></a>
# Values, serialization, and expressions

<a id="resumen"></a>
## Summary

Flektor exchanges data as `serde_json::Value` and JSON maps; domain types encapsulate identity,
version, state, and rules. Serialization is part of the contract when it reaches a document,
persistence, protocol, or plugin.

See [expressions and evaluation](#expresiones-y-evaluación) for the deterministic evaluator.

<a id="tipos-principales"></a>
## Main types

| Type | Purpose | Status |
| --- | --- | --- |
| `JsonObject` / `JsonMap` | aliases for `serde_json::Map<String, Value>` | Public (`flektor_sdk::plugins::api`). |
| `WorkflowDocument` | Graph document `apiVersion`, workflow metadata, nodes, `edges`, constants, hooks, tools, declared application functions, defers, and event catalog | Internal. |
| `WorkflowProgram` | Graph program or opaque reference to an extension-owned artifact | Internal; the domain does not interpret extension artifacts. |
| `NodeDefinition` | ID, operation, input, internal readiness view derived from `edges`, policies, output schema, cache, placement, and hermeticity | Internal. |
| `ValueExpr` / `PredicateExpr` | Typed representation of literals, references, and predicates | Internal. |
| `Version`, `DefinitionDigest`, `DocumentHash` | Semantic version, canonical bytes, and definition fingerprints | Internal/compatibility-sensitive. |
| `ExecutionId`, `RunId`, `InvocationId`, `NodeId`, `DefinitionHash`, `TransitionId` | Validated durable identifiers with transparent string serialization | Internal; persisted legacy strings remain readable. |
| `StreamDelivery`, `ExecutionStateFields` | Typed projections of engine wake metadata and execution-state keys | Internal; preserve the existing JSON field names and unknown legacy values. |
| `IdempotencyKey`, `RequestFingerprint` | Deduplication and request-identity hash | Internal/serializable. |
| `Invocation`, `OperatorOutput` | Neutral connector input and output | Public in the plugin API. |

<a id="serialización-y-canonicalización"></a>
## Serialization and canonicalization

`WorkflowDocument::from_json_str` and `from_yaml_str` limit input size before parsing;
`canonicalize_authoring` normalizes the document. The public SDK's `Document::parse` accepts JSON or
YAML, and `Document::yaml` emits YAML; equivalent documents produce the same canonical identity.
JSON and YAML are required authoring representations for each remote SDK. `DocumentHash` computes
definition and node bytes and hashes. The plugin API canonicalizes objects with `BTreeMap` when
computing `catalog_fingerprint`, so the ordering of capabilities, ports, operators, and backends
does not change the digest.

`sha256_json` does **not** canonicalize: it hashes the exact bytes emitted by `serde_json::to_vec`.
Use the owning canonicalization when a hash identifies a Flektor contract.

<a id="durable-identifiers-and-engine-state"></a>
## Durable identifiers and engine state

Execution, run, invocation, node, definition-hash, and transition identifiers use private-field
newtypes backed by `Arc<str>`. Constructors and `TryFrom` validate new input; transparent serde keeps
their persisted representation as JSON strings. Deserialization retains historical string values
so old durable records remain readable. `ExecutionRef::unassigned()` creates an explicit placeholder
that fails validation until the Host assigns it.

`WakePayload` carries stream retry metadata as `StreamDelivery`. Its serde adapter keeps the existing
`event.streamControlId`, `event.streamDeliveryId`, and `event.streamRetryAttempt` keys. Poll-generation
metadata and user event data keep their existing JSON representation.

`ExecutionStateFields::from_json_map` decodes engine-owned state keys; its serde form is the same flat
JSON object. `StateMapExt` reads and writes single engine-owned keys on a state map, and
`NodeStatesExt` projects node statuses. Unknown keys and known keys with malformed legacy values remain in
`additional`. The `statuses` projection stays owned by the node-status authority, and state-map
builders do not accept the unused `outputs` argument.

<a id="ejemplo-digest-neutral-y-salida-de-operador"></a>
## Example: neutral digest and operator output

```rust
use flektor_sdk::plugins::api::{OperatorOutput, sha256_json};
use serde_json::json;

fn output() -> Result<OperatorOutput, serde_json::Error> {
    let value = json!({"status": "ok", "items": [1, 2]});
    let digest = sha256_json(&value)?;
    Ok(OperatorOutput {
        output: json!({"payload": value, "digest": digest}),
        ..Default::default()
    })
}
```

<a id="validaciones-y-restricciones"></a>
## Validation and constraints

Documents limit bytes, nodes, and edges; tool pins must match the map key. `IdempotencyKey` does
not accept empty values, surrounding whitespace, or more than 256 bytes. `RequestFingerprint`
requires `sha256:` followed by 64 lowercase hexadecimal characters. Plugin manifests require a
segmented lowercase ASCII namespace, SemVer, non-empty identifiers, and consistent modes/backends.

<a id="compatibilidad"></a>
## Compatibility

Schemas under `contracts/1.0.0`, canonical digests, serialized representations, and fixtures are
compatibility-sensitive. There is no claim of arbitrary document migration; validation, fixtures,
and a migration chain currently cover durable control version 1→1.

Code does not add fields to the Graph document. Its manifests and codecs have their own source under
`extensions/code/contracts`; see [31: Code extension](31-code-extension.md).

<a id="código-fuente-y-referencias"></a>
## Source code and references

- `plugins/api/src/api/types.rs`.
- `engine/host-api/src/domain/workflow/document/{model,canonicalize,hash}.rs`.
- `engine/host-api/src/domain/runtime/idempotency.rs`.
- `engine/host-api/src/domain/context/identifiers.rs` and `engine/host-api/src/domain/state/keys.rs`.
- `engine/host-api/src/domain/state/snapshot/durable.rs`.
- `plugins/api/src/api/neutral.rs`.
- `contracts/1.0.0/schemas/authoring.schema.json` and fixtures in `contracts/1.0.0/fixtures/`.

<a id="expresiones-y-evaluación"></a>
## Expressions and evaluation

### Summary

Expressions are resolved deterministically against an `Env`. Before executing a node, the planner
resolves its input JSON; expressions do not call external services directly. Declared application
functions are the explicit `$call` seam. The module is private, so direct examples are for internal
workspace composition.

<a id="modelo-y-api-de-rust"></a>
### Rust model and API

`ValueExpr` builds literals, bytes, objects/lists, and references with `field`, `at`, and `to_json`.
`ExpressionResolver::{resolve, resolve_owned, evaluate}` traverses JSON values without cloning when
there is no change. `Env` contains the event, context, node outputs/errors/status, variables,
configuration, constants, execution identity, and iteration item. `Environment::as_env` creates
that environment.

Supported references: `@event`, `@context`, `@variables`, `@config`, `@consts`, `@execution`,
`@node`, `@error` (only in `retry_if`), `@outcome` (only in lifecycle hooks), `@item` (only in
`$filter`/`$find`/`$map`), and `@secret`. Secrets are denied, redacted, or exposed according to
`SecretMode`; `Env::empty()` uses `Deny` by default.

Objects with a single `$...` key are evaluated by `OperatorEvaluator`. It provides comparison and
logic operators, JSON transformations, and aggregates. Math is behind the `math` feature. `$math`
accepts a formula string or an object with a formula and optional variables. It uses the reviewed
`fasteval` 0.2.4 grammar: decimal and scientific numeric literals with optional engineering
suffixes (`p`, `n`, `u`, `µ`, `m`, `k`, `M`, `G`, or `T`); ASCII identifiers matching
`[A-Za-z_][A-Za-z_0-9]*`; `+ - * / % ^`; unary `+ - !`; comparisons; `&&`/`||` (also `and`/`or`);
and `()` or `[]` grouping. Function calls are restricted to `abs`, `min`, `max`, `floor`, `ceil`,
`round`, `int`, and `sign`; other calls are rejected. `NaN` and `inf` literals parse but cannot be
returned as results. Formula input is limited to 4096 UTF-8 bytes and nesting depth 32; at most 128
variables are accepted. Variables are converted to `f64`; integer inputs outside the safe range
±(2^53−1) are rejected, booleans map to 1 or 0, and strings or other JSON values are rejected.
Results are normalized as JSON numbers; non-finite results and integral values outside the safe
integer range are rejected. The compatibility corpus in `engine/core/src/expressions/math.rs` compares
result bit patterns so dependency or parser changes cannot silently change replayed formulas. Do
not infer operators or numeric behavior from another language.

An operator evaluates each argument once. A string or nested JSON value returned by a reference is
data, even when it begins with `@` or contains an object shaped like an operator. This also applies
to secret text exposed by the caller's `SecretMode`.

The opt-in `decimal` Cargo feature adds the deterministic `$decimal` formula operator beside
`$math`. It uses exact base-10 arithmetic with a default precision of 34 digits and a maximum of 38,
and supports nine named rounding modes. Tier 1 includes arithmetic, comparisons, conditionals, and
the basic numeric functions; Tier 2 adds `exp`, `ln`, `log10`, `cbrt`, and `nthRoot`. The formula is
bounded to 4,096 bytes, 1,024 nodes, depth 64, and 128 variables. JSON-number inputs and decimal
strings are accepted; pass a decimal string when a value needs more precision than its JSON number
can represent. Results use a JSON number only when its canonical representation is exact and within
the safe integer profile; other results are strings. Set `as` to `"string"` to always return text.
The default SDK feature set and `$math` behavior are unchanged. `$math` remains separate from the
exact decimal semantics of `$decimal`.

### Application expression functions

A workflow can declare versioned application functions in its top-level `functions` array and call
them with `$call`. A declaration pins the qualified name, version, arity, and optional argument and
result schemas; it participates in the canonical document digest. The Host rejects a definition if
it cannot provide each declaration. Functions receive JSON values and are expected to be pure; I/O,
clock reads, and random choices belong in operation nodes.

The evaluator remains synchronous. Rust Host and kernel registrations run inline; a managed TypeScript
Host resolves missing calls in batches through the PortBridge and reevaluates with memoized results.
A TypeScript Host with PostgreSQL durability does not call application functions, and it rejects a
workflow that declares one.
The Wasm kernel invokes synchronous JavaScript callbacks and rejects Promise results. Kernel
callbacks have no interruptible timeout; applications must keep them pure and fast. Defaults bound
Host evaluations to 64 calls, 256 KiB for arguments and results, 100 ms per call, and eight
resolution rounds. Durable executions record successful results with the journal event that used
them, so replay does not call application code again. A missing replay result is a divergence error.
Kernel callbacks receive JSON values; represent exact decimal values as strings. There is no
`decimal: true` function option.

Owners and evidence: `engine/core/src/expressions/{function,env,budget,plan/operator_eval}.rs`,
`engine/core/src/application/validate/`, `engine/runtime/src/execute/executor.rs`,
`engine/runtime/src/adapters/remote/expression_functions.rs`,
`engine/core/src/kernel/{profile,run,wasm_binding}.rs`, `sdk/rust/src/runtime/builder.rs`,
`sdk/typescript/packages/sdk/src/expression-functions.ts`,
`sdk/typescript/packages/sdk/src/__tests__/application-functions.conformance.test.ts`, and
`contracts/1.0.0/schemas/authoring.schema.json`.

### Lightweight expression subset

The `flektor-core` package has an opt-in `lite` feature for consumers that need a small
deterministic evaluator without enabling the full expression evaluator. It depends on `serde`; the
`full` feature remains the default and includes `lite-composite`.

The core `lite` subset accepts JSON scalar literals, dot-separated paths rooted at `@context` or
`@event`, `$eq`, `$neq`, `$lt`, `$lte`, `$gt`, `$gte`, and the logical operators `$all`, `$any`,
and `$not`. Bracket path segments, `$in`, string length, regex/date/arithmetic operators, secret
references, other reference roots, and references or operators nested in JSON literals are
rejected with construction-specific errors.

The optional `lite-composite` feature adds composite JSON literals, structural array/object
equality, and array `$length`. It is enabled by `full`. `full` and `lite` use the shared JSON
semantic helpers, and property tests compare their results for the supported subset.

Owners and evidence: `engine/core/src/expressions/lite.rs`,
`engine/core/tests/lite_{dependency,equivalence,validation}.rs`, and the `lite` feature declarations
in `engine/core/Cargo.toml`.

### Internal example: expression resolution

The resolver is an internal expressions API, not a supported public Rust SDK import. Its owner is
`engine/core/src/expressions/resolve.rs` and its environment is defined in
`engine/core/src/expressions/env.rs`.

```text
Env { event: &event, ..Env::empty() }
ExpressionResolver::resolve_owned(&expression, &env)
```

This is the internal resolution path used by `Planner::resolve_input_with_generation`.

<a id="errores-determinismo-y-límites"></a>
### Errors, determinism, and limits

Unknown references, invalid paths, secrets without lookup, and disallowed context produce
`ExprError`; resolution fails when depth exceeds `MAX_DEPTH`. Resolution does not use a clock, RNG,
or network. An expression can still read execution fields already fixed by the runtime, such as
`@execution.now`; the durable runtime owns the decision about when that value is fixed.

One evaluation shares a step budget and an output-byte budget across nested operators. Defaults are
100,000 steps and 4 MiB of output; callers using the full Rust expression API can set
`EvaluationLimits` up to 1,000,000 steps and 64 MiB. The stable `LimitExceeded` diagnostic reports
which budget ended without including an input value. `$join` also keeps its existing 64 KiB text
limit.

The generated operator catalog records each operator's time complexity, allocation behavior, and
output bound. Operators share the active output budget and the 10,000-item collection cap. Decimal
operators preserve signed 128-bit integer arithmetic and return unrepresentable JSON numbers as
decimal strings rather than rounding through binary floating point.

<a id="código-fuente-y-tests-relacionados"></a>
### Related source code and tests

- `engine/core/src/expressions/{value,env,function,resolve,reference,operators,budget,math,numeric,catalog}.rs`,
  `engine/core/src/expressions/operators/tier1.rs`, and
  `engine/core/src/expressions/plan/{durable,operator_eval}.rs`.
- `engine/core/src/application/plan/planner.rs`: integration with input resolution.
- `engine/core/src/application/validate/expressions.rs`: validation before execution.

Workflow schemas use the shared, bounded Flektor JSON Schema profile described in
[07](07-workflow-definition-and-composition.md#perfil-de-json-schema-de-flektor). Expression
resolution does not add schema keywords or evaluate `$ref`.

In the explicit `conformance` profile, the Rust Host also exposes the operator
`FLEKTOR.EXPRESSION:EVALUATE`. It is a public workflow boundary for remote SDKs: it receives an
expression name and value, delegates to this same `OperatorEvaluator`, and returns the evaluated
value with the `rust-host-expression-evaluator` provenance. TypeScript only builds the document and
adapts the result; it does not replicate the evaluator's semantics or errors. The package is
installed from `apps/loopback/src/conformance.rs` and is not part of the minimum application composition.

<a id="operadores-de-strings-y-fechas"></a>
### String and date operators

The catalog includes `$join` for ordered string lists and the date operators `$dateParse`,
`$dateFormat`, `$dateAddDays`, and `$dateCompare`. Existing tagged dates remain accepted and those
operators retain their tagged `$dateParse` and `$dateAddDays` results; date strings in `YYYY-MM-DD`
form are also accepted. `$dateAddMonths` and `$dateAddYears` clamp to the last day of the target
month, and `$dateDiff` counts calendar days or month boundaries (years truncate month differences
toward zero). `$startOfMonth`, `$endOfMonth`, `$dayOfWeek` (ISO 1–7), `$isoWeek`, `$daysInMonth`,
and `$isLeapYear` use the proleptic Gregorian calendar. `$addBusinessDays` excludes Saturday,
Sunday, and an optional list of at most 10,000 holiday dates.

`$timeParse` accepts RFC 3339 or one of the listed `YYYY-MM-DDTHH:mm:ss` patterns with zero, three,
six, or nine fractional digits. Pattern labels ending in `Z` include an offset placeholder formatted
as `±HH:MM`; those inputs require an explicit offset. A pattern without an offset requires an explicit
IANA `zone`. `$timeFormat` accepts those patterns, `YYYY-MM-DD`, and `RFC3339`; its
optional `zone` defaults to UTC. `$timeCompare`, inclusive `$timeBetween`, and `$timeDiff` compare
RFC 3339 instants; elapsed differences truncate toward zero in nanoseconds through weeks. `$timeAdd`
accepts ISO 8601 years, months, weeks, days, hours, minutes, and seconds, with fractions only on
seconds. Week durations stand alone; calendar units apply in `zone` (UTC by default), then clock
units apply as elapsed time. All instant inputs and outputs stay in years 0000 through 9999.
`$timeTruncate`
supports second, minute, hour, day, Monday-start week, month, quarter, and year. `$toZone` returns
the instant with the named zone's numeric offset. `$epochToTime` and `$timeToEpoch` accept seconds or
milliseconds; conversion to integer epoch units truncates toward zero.

The embedded IANA database is pinned to **2025b** and recorded by engine semantics version `1.0.1`.
Unknown literal zones fail plan compilation. Local times in daylight-saving gaps or overlaps fail
instead of selecting an offset. Leap seconds are unsupported. RFC 3339 outputs from parsing,
arithmetic, truncation, and epoch conversion are normalized to UTC with `Z`. The TypeScript operator
catalog exports both its catalog version and the pinned time-zone database version. Source:
`engine/core/src/expressions/{catalog,operators/date_time}.rs`, the generated operator catalog, and
`engine/core/tests/date_time_operators.rs`.

### Tier 1 pure operators

`$between` is inclusive and uses the evaluator's typed JSON ordering. `$in`, `$includes`, and
`$indexOf` compare JSON values structurally; a literal `$in` haystack is indexed when the plan is
compiled. Numeric arithmetic uses checked signed 128-bit integers and exact base-10 decimals. `$div`
defaults to 18 decimal places and accepts precision through 38. `$round`, `$floor`, `$ceil`, and
`$trunc` default to scale zero; negative scales round to powers of ten. `$round` accepts the nine
named modes from MATH-00. If a result cannot be represented exactly as a JSON number, it is returned
as a decimal string.

Text counts and substring positions use Unicode scalar values; `*Bytes` operators use UTF-8 byte
offsets and reject non-character boundaries. Trim operators use Unicode whitespace, while case
mapping follows the pinned Rust toolchain's Unicode tables without normalization. `$split` uses a
literal separator and can limit its number of output parts. `$regexTest` and `$regexMatch` use the
linear-time regex engine with a 4 KiB pattern cap, a 1 MiB text cap, and a 1 MiB compiled-regex size
cap. Literal patterns compile with the expression plan; dynamic patterns use a 128-entry cache.
Backreferences and lookaround are unsupported. `$regexMatch` returns the first match, its Unicode
scalar index, and numbered and named groups, or `null` when nothing matches.

Base64 operators accept standard or URL-safe alphabets and padded or unpadded forms. Encoded bytes
are JSON arrays of numbers from 0 through 255. Hex output is lowercase. URI component encoding
escapes slashes; path encoding preserves slash separators, and path decoding preserves encoded
`%2F` so it cannot merge path segments. JSON parsing and stringification are limited to 4 MiB and
the expression depth limit; stringification emits canonical JSON. Every parsed or produced array
and object is capped at 10,000 items or entries.

`$sha256`, `$sha512`, `$sha3_256`, `$blake3`, `$hmac`, and `$hashBucket` operate on canonical JSON
bytes. `$hmac` accepts SHA-256 or SHA-512 and resolves its key through `@secret`; the returned digest
is not redacted. `$hashBucket` uses SHA-256 and unbiased range reduction. `$uuid` produces a stable
UUID-shaped value from the execution, node, and attempt identity, so replay of the same identity
returns the same value.

`$sort` and `$sortBy` are stable. `$sortBy` accepts multiple path entries with per-key direction
and null placement. `$some` and `$every` stop at the first decisive item; `$flatMap` requires an
array result per source item. `$groupBy`, `$countBy`, and `$keyBy` use the canonical JSON text of
each key as the output object key; string keys therefore include their JSON quotes. Grouped item
order follows source order, and `$keyBy` keeps the last item for duplicate keys. `$keys`, `$values`,
and `$entries` use canonical key order. `$get` and `$has` use the existing bounded path syntax, and
`$fromEntries` requires two-item arrays with string keys.

Each catalog row records complexity, allocation behavior, and output bounds. The shared evaluation
budget defaults to 100,000 steps and 4 MiB output, with hard maxima of 1,000,000 steps and 64 MiB.

### Tier 2 and Tier 3 pure operators

The EXPR-03 operators use catalog version 6 (version 7 when the decimal profile is enabled). Set
operators compare canonical JSON values, remove duplicates, and preserve first appearance order.
`$uniqueBy` evaluates `by` once per source element in `@item` scope. `$sumBy`, `$avgBy`, `$minBy`,
and `$maxBy` evaluate `select` and optional `where` per element; an empty sum is zero, while an
empty average or extreme is `null`. `$partition` returns `matched` and `unmatched` arrays. `$chunk`
keeps a partial final chunk, `$zip` stops at the shorter input, and `$range` is half-open with a
default step of one. Its step must be nonzero; a step pointing away from the end produces an empty
array.

`$median` and `$percentile` use exact decimal ordering. Percentiles accept values from zero through
one, default to linear interpolation, and also support `nearestRank`. `$variance` and `$stddev` are
population statistics rounded to 18 decimal places with half-even rounding. `$mode` accepts any JSON
values and breaks ties using the evaluator's typed order. These statistics reject empty input.

`$template` substitutes dotted paths from `values`; `defaults` may provide a value keyed by the full
placeholder path. Missing values without defaults are errors. `escape` is `none` by default and may
be `json` for JSON string-content escaping or `url` for uppercase percent encoding. Literal template
text is parsed into the expression plan. Template source is limited to 64 KiB and all output uses the
active output-byte budget.

Padding, truncation, capitalization, and masking count Unicode scalar values. `$lengthBytes` counts
UTF-8 bytes, while `$lengthGraphemes` uses the locked Unicode segmentation tables. `$normalize`
supports NFC and NFKC. `$slugify` applies NFKD, removes combining marks, folds text to lowercase
ASCII letters and digits, and joins runs of other characters with one hyphen. The regex operators
use the linear-time regex engine, cap patterns at 4 KiB and text at 1 MiB, and accept `i`, `m`, and
`s` flags. `$regexMatchAll` returns at most 10,000 matches; `$regexReplace` supports capture-group
references; `$regexSplit` limits the number of returned fields to 10,000 by default.

`$pow` accepts integer exponents from -64 through 64; negative powers and `$ratio` and `$percent`
use 18 decimal places with half-even rounding. `$sqrt` is deterministic at the same precision.
`$formatNumber` and `$parseNumber` take explicit one-character separators and do not use locale;
grouped input uses groups of three digits. `$gcd`, `$lcm`, and bitwise operators use signed 64-bit
integers. Shift counts range from zero through 63; left shift wraps and right shift is arithmetic.
`$percent` returns `value / total * 100`, and `$ratio` returns `value / total`.

Object updates are immutable and bounded by the depth, item, and output limits. `$set` uses
dot-separated object paths. `$flattenObject` and `$unflatten` use escaped JSON Pointer paths. `$diff`
returns ordered JSON Patch-style `add`, `remove`, and `replace` records; arrays are replaced as a
whole. `$mergeDeep` recursively merges objects and replaces other values, including arrays. `$rename`
fails when both old and new keys exist. `$mapValues` scopes `@item` to each value; `$mapKeys` scopes it
to each key and fails on duplicate output keys. `$switch` compares canonical JSON values and returns
the first matching `then`, or `default` (or `null` when absent); `$default` uses its right operand
only when the left operand is `null`, and `$xor` applies evaluator truthiness.

`$csvParse` treats the first row as unique, non-empty headers, returns all cells as strings, and caps
tables at 1,000 data rows and 100 columns. `$csvFormat` writes selected columns in the requested
order, emits empty cells for missing values, and uses CRLF rows. Both are limited to 1 MiB. `$xmlParse`
returns a root-name object; attributes use `@name`, text uses `#text`, and repeated children become
arrays. It accepts predefined and numeric XML references, rejects DTDs and declared entities, and
limits input to 1 MiB and depth to the engine maximum.

`$queryParse` and `$queryBuild` use form URL encoding: spaces become `+`, duplicate keys parse as
arrays, and object keys are emitted in canonical order. `$uriParse` requires an absolute URI and
rejects credentials. `$uuidV5` accepts a UUID namespace and text name. `$crc32` returns lowercase
IEEE CRC-32 over canonical JSON bytes; `$xxhash` returns lowercase xxHash64 with seed zero over the
same bytes. `$constantTimeEq` compares equal-length strings in constant time and returns `false`
immediately for different lengths. Encodings, hashes, tables, and URI input have one-MiB limits.

### Operator catalog

The [expression operator reference](../reference/expression-operators.md) lists the accepted argument
shapes, result kinds, resource bounds, and runnable forms generated from the Rust evaluator.

`$sort` compares JSON values in this order: null, boolean, number, string, array, object. Numbers use
numeric value, strings use Unicode scalar order, arrays compare item by item, and objects compare
values by canonical key order. Sorting is stable. `by` accepts one path or an ordered array of path
entries; each entry can set `order` to `ASC` or `DESC` and `nulls` to `FIRST` or `LAST`.
