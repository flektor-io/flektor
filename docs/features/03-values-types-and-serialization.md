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

`StateKeys::fields` decodes engine-owned state keys into `ExecutionStateFields`; its serde form is the
same flat JSON object. Unknown keys and known keys with malformed legacy values remain in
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
`engine/kernel/src/{profile,run,wasm_binding}.rs`, `sdk/rust/src/runtime/builder.rs`,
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
installed from `sdk/rust/src/conformance.rs` and is not part of the minimum application composition.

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

The catalog below is generated from the Rust evaluator metadata. Its examples use the forms accepted
by the evaluator and its result kinds, purity, introduction version, and argument shapes also drive
the TypeScript builders and DSL schema. Generated TypeScript is split into bounded modules so each
source file stays within the repository's size gate.

<!-- BEGIN GENERATED EXPRESSION CATALOG -->

Catalog version 9; IANA time zone database 2025b.

| Operator | Shape and fields | Result | Since | Pure | Complexity | Allocation | Output bound | Summary | Valid example |
| --- | --- | --- | ---: | :---: | --- | --- | --- | --- | --- |
| `$abs` | unary | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Returns the absolute value of a number with checked overflow. | `{"$abs":[-3]}` |
| `$add` | array(2) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Adds two exact decimal numbers with checked overflow. | `{"$add":[1,2]}` |
| `$addBusinessDays` | object; required: value, days; optional: holidays | text | 5 | yes | O(h log h + log d log h); holidays ≤ 10,000 | bounded holiday vector and one result value | active output-byte budget | Adds business days, excluding weekends and an optional bounded holiday list. | `{"$addBusinessDays":{"days":1,"value":"2025-01-03"}}` |
| `$all` | variadicArray | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Returns true when every value is truthy. | `{"$all":[true,1]}` |
| `$any` | variadicArray | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Returns true when at least one value is truthy. | `{"$any":[false,1]}` |
| `$avg` | object, array, reference, or dynamic expression; object fields: required from; optional where, select | number | 2 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the arithmetic mean of selected numeric values. | `{"$avg":{"from":[2,4]}}` |
| `$avgBy` | object; required: from, select; optional: where | number | 6 | yes | O(n) in bounded input size | bounded result allocation | one JSON scalar | Returns the exact average of a projected numeric selection. | `{"$avgBy":{"from":[2,4],"select":"@item"}}` |
| `$base64Decode` | object; required: value; optional: variant, padding | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Decodes standard or URL-safe base64 into a bounded byte array. | `{"$base64Decode":{"value":"SGk="}}` |
| `$base64Encode` | object; required: value; optional: variant, padding | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Encodes UTF-8 text or a byte array as standard or URL-safe base64. | `{"$base64Encode":{"value":"Hi"}}` |
| `$between` | array(3) | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is between two typed-order bounds, inclusive. | `{"$between":[2,1,3]}` |
| `$bitAnd` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Applies signed 64-bit AND to two integers. | `{"$bitAnd":[6,3]}` |
| `$bitNot` | unary | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Applies signed 64-bit NOT to an integer. | `{"$bitNot":[1]}` |
| `$bitOr` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Applies signed 64-bit OR to two integers. | `{"$bitOr":[4,1]}` |
| `$bitXor` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Applies signed 64-bit XOR to two integers. | `{"$bitXor":[7,3]}` |
| `$blake3` | unary | text | 3 | yes | O(n) | canonical byte buffer and bounded digest result | active output-byte budget | Returns the BLAKE3 digest of canonical JSON bytes. | `{"$blake3":[{"a":1}]}` |
| `$call` | object; required: fn, args; optional: none | any | 7 | yes | O(1) | bounded result allocation | one source value and active output-byte budget | Calls a declared, versioned application function with evaluated positional arguments. | `{"$call":{"args":[2],"fn":"app.double"}}` |
| `$capitalize` | unary | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Uppercases the first Unicode scalar and lowercases the rest. | `{"$capitalize":["flektor"]}` |
| `$ceil` | object; required: value; optional: scale | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Rounds a number toward positive infinity at a decimal scale. | `{"$ceil":{"scale":1,"value":1.25}}` |
| `$chunk` | object; required: from, size; optional: none | collection | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Splits an array into bounded chunks with a final partial chunk when needed. | `{"$chunk":{"from":[1,2,3],"size":2}}` |
| `$clamp` | array(3) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Clamps a number to inclusive lower and upper bounds. | `{"$clamp":[5,0,4]}` |
| `$coalesce` | variadicArray | any | 2 | yes | O(1) | bounded result allocation | one source value and active output-byte budget | Returns the first value that is neither null nor an empty string. | `{"$coalesce":[null,"ready"]}` |
| `$concat` | variadicArray | text | 2 | yes | O(n) | bounded result allocation | active output-byte budget | Concatenates the display form of its arguments. | `{"$concat":["order-",7]}` |
| `$concatArrays` | variadicArray | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Concatenates bounded arrays in argument order. | `{"$concatArrays":[[1],[2,3]]}` |
| `$constantTimeEq` | array(2) | boolean | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Compares two strings in constant time after checking their lengths. | `{"$constantTimeEq":["token","token"]}` |
| `$contains` | array(2) | boolean | 2 | yes | O(n) | no result buffer | one JSON scalar | Checks whether the first display value contains the second. | `{"$contains":["flektor","lek"]}` |
| `$count` | object, array, reference, or dynamic expression; object fields: required from; optional where, select | number | 2 | yes | O(n) | bounded result allocation | one JSON scalar | Counts source items that satisfy the optional predicate. | `{"$count":{"from":[1,2,3]}}` |
| `$countBy` | object; required: from, by; optional: none | object | 3 | yes | O(n) | bounded key index and result map | 10,000 items or entries and active output-byte budget | Counts items by a canonically encoded grouping key. | `{"$countBy":{"by":"@item","from":[1,1,2]}}` |
| `$crc32` | unary | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Returns lowercase CRC-32/ISO-HDLC hex for canonical JSON bytes. | `{"$crc32":["value"]}` |
| `$csvFormat` | object; required: columns, rows; optional: none | text | 6 | yes | O(n) | bounded parser or formatter buffer and result value | active output-byte budget | Formats a bounded inline table as RFC 4180 CSV with CRLF line endings. | `{"$csvFormat":{"columns":["name"],"rows":[{"name":"Ada"}]}}` |
| `$csvParse` | unary | collection | 6 | yes | O(n) | bounded parser or formatter buffer and result value | 10,000 items or entries and active output-byte budget | Parses a bounded CSV table whose first row contains unique column names. | `{"$csvParse":["name\r\nAda"]}` |
| `$dateAddDays` | object; required: value, days; optional: none | object | 2 | yes | O(1) | bounded result allocation | 10,000 items or entries and active output-byte budget | Adds calendar days to a tagged date or YYYY-MM-DD string and returns a tagged date. | `{"$dateAddDays":{"days":1,"value":{"__flektor_date":"2025-01-01"}}}` |
| `$dateAddMonths` | object; required: value, months; optional: none | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Adds calendar months and clamps to the final day of the target month. | `{"$dateAddMonths":{"months":1,"value":"2025-01-31"}}` |
| `$dateAddYears` | object; required: value, years; optional: none | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Adds calendar years and clamps leap days to the final day of February. | `{"$dateAddYears":{"value":"2024-02-29","years":1}}` |
| `$dateCompare` | object; required: left, right; optional: none | number | 2 | yes | O(1) | no result buffer | one JSON scalar | Compares tagged dates or YYYY-MM-DD strings and returns -1, 0, or 1. | `{"$dateCompare":{"left":{"__flektor_date":"2025-01-01"},"right":{"__flektor_date":"2025-01-02"}}}` |
| `$dateDiff` | object; required: from, to; optional: unit | number | 5 | yes | O(1) | no result buffer | one JSON scalar | Returns the signed difference between calendar dates in days, months, or years. | `{"$dateDiff":{"from":"2025-01-01","to":"2025-01-03"}}` |
| `$dateFormat` | object; required: value, format; optional: none | text | 2 | yes | O(1) | bounded result allocation | active output-byte budget | Formats a tagged date or YYYY-MM-DD string using a supported date pattern. | `{"$dateFormat":{"format":"DD/MM/YYYY","value":{"__flektor_date":"2025-01-02"}}}` |
| `$dateParse` | object; required: value, format; optional: none | object | 2 | yes | O(1) | bounded result allocation | 10,000 items or entries and active output-byte budget | Parses a string into a tagged date. | `{"$dateParse":{"format":"YYYY-MM-DD","value":"2025-01-02"}}` |
| `$dayOfWeek` | object; required: value; optional: none | number | 5 | yes | O(1) | no result buffer | one JSON scalar | Returns the ISO weekday number from 1 (Monday) through 7 (Sunday). | `{"$dayOfWeek":{"value":"2025-01-06"}}` |
| `$daysInMonth` | object; required: value; optional: none | number | 5 | yes | O(1) | no result buffer | one JSON scalar | Returns the number of days in the calendar month. | `{"$daysInMonth":{"value":"2024-02-01"}}` |
| `$default` | array(2) | any | 6 | yes | O(n) in bounded input size | bounded result allocation | one source value and active output-byte budget | Returns the fallback only when the first value is null. | `{"$default":[null,"fallback"]}` |
| `$diff` | array(2) | collection | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns a bounded JSON Patch-shaped diff between two values. | `{"$diff":[{"a":1},{"a":2}]}` |
| `$difference` | array(2) | collection | 6 | yes | expected O(n + m); canonical-value index | canonical-value index and bounded result array | 10,000 items or entries and active output-byte budget | Keeps first-side values that do not occur canonically on the second side. | `{"$difference":[[1,2],[2]]}` |
| `$distinct` | object; required: from; optional: none | collection | 2 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Keeps the first occurrence of each canonically equal item. | `{"$distinct":{"from":[1,1,2]}}` |
| `$div` | object; required: left, right; optional: precision, mode | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Divides exact decimal numbers using bounded precision and explicit rounding. | `{"$div":{"left":1,"mode":"HALF_EVEN","precision":6,"right":3}}` |
| `$drop` | object; required: from, count; optional: none | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns the source array after dropping a bounded number of leading items. | `{"$drop":{"count":1,"from":[1,2,3]}}` |
| `$endOfMonth` | object; required: value; optional: none | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Returns the final calendar day of the input month as YYYY-MM-DD. | `{"$endOfMonth":{"value":"2024-02-01"}}` |
| `$endsWith` | array(2) | boolean | 3 | yes | O(n) | no result buffer | one JSON scalar | Checks whether a string ends with a suffix. | `{"$endsWith":["flektor","tor"]}` |
| `$entries` | unary | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns object entries as key-value pairs in canonical key order. | `{"$entries":[{"a":1}]}` |
| `$epochToTime` | object; required: value; optional: unit | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Converts checked Unix seconds or milliseconds to a UTC RFC 3339 instant. | `{"$epochToTime":{"value":0}}` |
| `$eq` | array(2) | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Compares two values using canonical JSON equality. | `{"$eq":[1,1]}` |
| `$every` | object; required: from, where; optional: none | boolean | 3 | yes | O(n) | no result buffer | one JSON scalar | Returns true when every item matches, stopping at the first failure. | `{"$every":{"from":[1,2],"where":{"$gt":["@item",0]}}}` |
| `$filter` | object; required: from, where; optional: none | collection | 2 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Keeps source items whose predicate is truthy. | `{"$filter":{"from":[1,2],"where":{"$gt":["@item",1]}}}` |
| `$find` | object; required: from, where; optional: none | any | 2 | yes | O(n) | bounded result allocation | one source value and active output-byte budget | Returns the first source item whose predicate is truthy. | `{"$find":{"from":[1,2],"where":{"$gt":["@item",1]}}}` |
| `$first` | unary | any | 3 | yes | O(n) | bounded result allocation | one source value and active output-byte budget | Returns the first array item, or null for an empty array. | `{"$first":[[1,2]]}` |
| `$flatMap` | object; required: from, to; optional: none | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Maps each source item and concatenates bounded result arrays. | `{"$flatMap":{"from":[1,2],"to":["@item"]}}` |
| `$flatten` | object; required: from; optional: depth | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Flattens nested arrays to a bounded depth. | `{"$flatten":{"from":[[1],[2]]}}` |
| `$flattenObject` | unary | object | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Flattens nested objects into escaped JSON Pointer paths. | `{"$flattenObject":[{"a":{"b":1}}]}` |
| `$floor` | object; required: value; optional: scale | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Rounds a number toward negative infinity at a decimal scale. | `{"$floor":{"scale":1,"value":1.25}}` |
| `$formatNumber` | object; required: value; optional: decimals, decimalSeparator, groupSeparator, grouping, rounding | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Formats an exact number with explicit separators and no locale lookup. | `{"$formatNumber":{"decimals":2,"value":1234.5}}` |
| `$fromEntries` | unary | object | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Builds an object from bounded two-item key-value arrays. | `{"$fromEntries":[[["a",1]]]}` |
| `$gcd` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the greatest common divisor of two signed 64-bit integers. | `{"$gcd":[12,18]}` |
| `$get` | object; required: from, path; optional: default | any | 3 | yes | O(1) | bounded result allocation | one source value and active output-byte budget | Reads a bounded path, returning a default value when it is missing. | `{"$get":{"from":{"a":1},"path":"a"}}` |
| `$groupBy` | object; required: from, by; optional: none | object | 3 | yes | O(n) | bounded key index and result map | 10,000 items or entries and active output-byte budget | Groups items by canonical keys while preserving source order. | `{"$groupBy":{"by":"@item","from":[1,1,2]}}` |
| `$gt` | array(2) | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Checks whether the first number is greater than the second. | `{"$gt":[3,2]}` |
| `$gte` | array(2) | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Checks whether the first number is greater than or equal to the second. | `{"$gte":[2,2]}` |
| `$has` | object; required: from, path; optional: none | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a bounded path exists in a value. | `{"$has":{"from":{"a":1},"path":"a"}}` |
| `$hashBucket` | object; required: value, salt, buckets; optional: none | number | 3 | yes | O(n) | canonical byte buffer and bounded digest result | one JSON scalar | Assigns canonical input to a stable hash bucket using unbiased reduction. | `{"$hashBucket":{"buckets":10,"salt":"release","value":"tenant-1"}}` |
| `$hexDecode` | unary | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Decodes hexadecimal text into a bounded byte array. | `{"$hexDecode":["4869"]}` |
| `$hexEncode` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Encodes UTF-8 text or a byte array as lowercase hexadecimal. | `{"$hexEncode":["Hi"]}` |
| `$hmac` | object; required: algorithm, key, value; optional: none | text | 3 | yes | O(n) | canonical byte buffer and bounded digest result | active output-byte budget | Signs canonical JSON bytes with a secret key using HMAC-SHA-256 or HMAC-SHA-512; the output is not redacted. | `{"$hmac":{"algorithm":"sha256","key":"@secret.signing","value":{"id":1}}}` |
| `$if` | array(3) | any | 2 | yes | O(1) | bounded result allocation | one source value and active output-byte budget | Evaluates and returns the selected conditional branch. | `{"$if":[true,"yes","no"]}` |
| `$in` | array(2) | boolean | 3 | yes | O(n) | literal plan: bounded hash index; dynamic input: scan | one JSON scalar | Checks canonical membership in an array. | `{"$in":[2,[1,2,3]]}` |
| `$includes` | array(2) | boolean | 3 | yes | O(n) | bounded result allocation | one JSON scalar | Checks whether an array contains a canonically equal value. | `{"$includes":[[1,2],2]}` |
| `$indexOf` | array(2) | number | 3 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the first Unicode character or canonical array index, or -1. | `{"$indexOf":["flektor","k"]}` |
| `$intersect` | array(2) | collection | 6 | yes | expected O(n + m); canonical-value index | canonical-value index and bounded result array | 10,000 items or entries and active output-byte budget | Keeps first-side values that occur canonically on the second side. | `{"$intersect":[[1,2],[2,3]]}` |
| `$isArray` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is a JSON array. | `{"$isArray":[[]]}` |
| `$isBool` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is a JSON boolean. | `{"$isBool":[true]}` |
| `$isEmpty` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a string, array, or object has no entries. | `{"$isEmpty":[[]]}` |
| `$isLeapYear` | object; required: value; optional: none | boolean | 5 | yes | O(1) | no result buffer | one JSON scalar | Returns whether the input calendar year is a leap year. | `{"$isLeapYear":{"value":"2024-01-01"}}` |
| `$isNull` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is JSON null. | `{"$isNull":[null]}` |
| `$isNumber` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is a JSON number. | `{"$isNumber":[7]}` |
| `$isObject` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is a JSON object. | `{"$isObject":[{}]}` |
| `$isoWeek` | object; required: value; optional: none | object | 5 | yes | O(1) | no result buffer | 10,000 items or entries and active output-byte budget | Returns the ISO week-year and week number for a calendar date. | `{"$isoWeek":{"value":"2025-01-01"}}` |
| `$isString` | unary | boolean | 3 | yes | O(1) | no result buffer | one JSON scalar | Checks whether a value is a JSON string. | `{"$isString":["text"]}` |
| `$join` | object; required: items, separator; optional: skipEmpty | text | 2 | yes | O(n) | bounded result allocation | active output-byte budget | Joins string items with a separator and optional empty-item filtering. | `{"$join":{"items":["a","b"],"separator":"-"}}` |
| `$jsonParse` | unary | any | 3 | yes | O(n) | bounded result allocation | one source value and active output-byte budget | Parses bounded JSON text into a JSON value. | `{"$jsonParse":["{\"ok\":true}"]}` |
| `$jsonStringify` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Serializes a value as bounded canonical JSON text. | `{"$jsonStringify":[{"a":1}]}` |
| `$keyBy` | object; required: from, by; optional: none | object | 3 | yes | O(n) | bounded key index and result map | 10,000 items or entries and active output-byte budget | Indexes items by canonical keys, keeping the last value for duplicate keys. | `{"$keyBy":{"by":"@item","from":[1,2]}}` |
| `$keys` | unary | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns object keys in canonical order. | `{"$keys":[{"a":1}]}` |
| `$last` | unary | any | 3 | yes | O(n) | bounded result allocation | one source value and active output-byte budget | Returns the last array item, or null for an empty array. | `{"$last":[[1,2]]}` |
| `$lcm` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the least common multiple of two signed 64-bit integers. | `{"$lcm":[4,6]}` |
| `$left` | array(2) | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Returns the first count Unicode scalar values from a string. | `{"$left":["Flektor",3]}` |
| `$leftBytes` | array(2) | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Returns a UTF-8 string prefix by byte count at a character boundary. | `{"$leftBytes":["Flektor",3]}` |
| `$length` | object, array, reference, or dynamic expression; object fields: required from; optional where, select | number | 2 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the number of source items that satisfy the optional predicate. | `{"$length":{"from":["a","b"]}}` |
| `$lengthBytes` | unary | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the UTF-8 byte length of a string. | `{"$lengthBytes":["é"]}` |
| `$lengthGraphemes` | unary | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the Unicode grapheme-cluster count of a string. | `{"$lengthGraphemes":["flektor"]}` |
| `$lower` | unary | text | 2 | yes | O(n) | bounded result allocation | active output-byte budget | Converts a value's display form to lowercase. | `{"$lower":["FLEKTOR"]}` |
| `$lt` | array(2) | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Checks whether the first number is less than the second. | `{"$lt":[1,2]}` |
| `$lte` | array(2) | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Checks whether the first number is less than or equal to the second. | `{"$lte":[2,2]}` |
| `$map` | object; required: from, to; optional: none | collection | 2 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Transforms each source item using the expression in the item scope. | `{"$map":{"from":[1,2],"to":{"$concat":["@item","!"]}}}` |
| `$mapKeys` | object; required: from, to; optional: none | object | 6 | yes | O(n) in bounded input size | bounded result container and per-item evaluation state | 10,000 items or entries and active output-byte budget | Maps canonical object keys through a bounded expression. | `{"$mapKeys":{"from":{"a":1},"to":"@item"}}` |
| `$mapValues` | object; required: from, to; optional: none | object | 6 | yes | O(n) in bounded input size | bounded result container and per-item evaluation state | 10,000 items or entries and active output-byte budget | Maps object values through a bounded expression. | `{"$mapValues":{"from":{"a":1},"to":"@item"}}` |
| `$mask` | object; required: value, visible; optional: character | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Masks all but the requested trailing Unicode scalars. | `{"$mask":{"value":"12345678","visible":4}}` |
| `$math` | string or object; required: formula; optional: vars | number | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Evaluates a deterministic arithmetic formula. | `{"$math":{"formula":"x + 1","vars":{"x":2}}}` |
| `$max` | object, array, reference, or dynamic expression; object fields: required from; optional where, select | number | 2 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the greatest selected numeric value. | `{"$max":{"from":[2,4]}}` |
| `$max2` | array(2) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Returns the greater of two exact decimal numbers. | `{"$max2":[2,3]}` |
| `$maxBy` | object; required: from, select; optional: where | number | 6 | yes | O(n) in bounded input size | bounded result allocation | one JSON scalar | Returns the maximum of a projected numeric selection. | `{"$maxBy":{"from":[2,4],"select":"@item"}}` |
| `$median` | object; required: from; optional: none | number | 6 | yes | O(n) in bounded input size | bounded numeric scratch vector and one result value | one JSON scalar | Returns the median of numeric values using exact decimal ordering. | `{"$median":{"from":[1,3,2]}}` |
| `$merge` | variadicArray | object | 2 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Merges object arguments from left to right. | `{"$merge":[{"a":1},{"b":2}]}` |
| `$mergeDeep` | variadicArray | object | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Recursively merges bounded objects, replacing arrays and scalar values. | `{"$mergeDeep":[{"a":{"b":1}},{"a":{"c":2}}]}` |
| `$min` | object, array, reference, or dynamic expression; object fields: required from; optional where, select | number | 2 | yes | O(n) | bounded result allocation | one JSON scalar | Returns the least selected numeric value. | `{"$min":{"from":[2,4]}}` |
| `$min2` | array(2) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Returns the lesser of two exact decimal numbers. | `{"$min2":[2,3]}` |
| `$minBy` | object; required: from, select; optional: where | number | 6 | yes | O(n) in bounded input size | bounded result allocation | one JSON scalar | Returns the minimum of a projected numeric selection. | `{"$minBy":{"from":[2,4],"select":"@item"}}` |
| `$mod` | array(2) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Returns the exact decimal remainder with checked overflow. | `{"$mod":[7,3]}` |
| `$mode` | object; required: from; optional: none | any | 6 | yes | O(n) in bounded input size | bounded numeric scratch vector and one result value | one source value and active output-byte budget | Returns the most frequent value, breaking ties by typed JSON order. | `{"$mode":{"from":[1,1,2]}}` |
| `$mul` | array(2) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Multiplies exact decimal numbers with checked overflow. | `{"$mul":[2,3]}` |
| `$neg` | unary | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Negates an exact decimal number with checked overflow. | `{"$neg":[3]}` |
| `$neq` | array(2) | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Checks whether two values are not canonically equal. | `{"$neq":[1,2]}` |
| `$normalize` | object; required: value; optional: form | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Normalizes text using NFC or NFKC with pinned Unicode tables. | `{"$normalize":{"form":"NFC","value":"é"}}` |
| `$not` | unary | boolean | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Returns the negation of a value's truthiness. | `{"$not":[false]}` |
| `$now` | array(0) | text | 2 | no | O(1) | bounded result allocation | active output-byte budget | Returns the durable transition timestamp. | `{"$now":[]}` |
| `$nth` | array(2) | any | 3 | yes | O(n) | bounded result allocation | one source value and active output-byte budget | Returns the item at a zero-based array index, or null when absent. | `{"$nth":[[1,2],1]}` |
| `$omit` | object; required: from, keys; optional: none | object | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns an object without the listed top-level keys. | `{"$omit":{"from":{"a":1,"b":2},"keys":["b"]}}` |
| `$padEnd` | object; required: value, length; optional: with | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Pads text at the end to a Unicode-scalar length. | `{"$padEnd":{"length":3,"value":"a","with":"0"}}` |
| `$padStart` | object; required: value, length; optional: with | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Pads text at the start to a Unicode-scalar length. | `{"$padStart":{"length":3,"value":"a","with":"0"}}` |
| `$parseNumber` | object; required: value; optional: decimalSeparator, groupSeparator | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Parses a decimal string using explicit separators without locale lookup. | `{"$parseNumber":{"value":"1234.5"}}` |
| `$partition` | object; required: from, where; optional: none | object | 6 | yes | O(n) in bounded input size | bounded result container and per-item evaluation state | 10,000 items or entries and active output-byte budget | Splits source items into matched and unmatched arrays in source order. | `{"$partition":{"from":[1,2],"where":{"$gt":["@item",1]}}}` |
| `$percent` | object; required: value, total; optional: none | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns value divided by total as a percentage rounded to 18 places. | `{"$percent":{"total":4,"value":1}}` |
| `$percentile` | object; required: from, percentile; optional: method | number | 6 | yes | O(n) in bounded input size | bounded numeric scratch vector and one result value | one JSON scalar | Selects a numeric percentile using nearest-rank or linear interpolation. | `{"$percentile":{"from":[1,2,3],"percentile":0.5}}` |
| `$pick` | object; required: from, keys; optional: none | object | 2 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Selects named fields from an object. | `{"$pick":{"from":{"a":1,"b":2},"keys":["a"]}}` |
| `$pow` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Raises an exact decimal number to a bounded integer exponent. | `{"$pow":[2,3]}` |
| `$queryBuild` | unary | text | 6 | yes | O(n) | bounded parser or formatter buffer and result value | active output-byte budget | Builds a URL query string with keys in canonical order. | `{"$queryBuild":[{"q":"a b"}]}` |
| `$queryParse` | unary | object | 6 | yes | O(n) | bounded parser or formatter buffer and result value | 10,000 items or entries and active output-byte budget | Parses a query string and groups duplicate keys into arrays. | `{"$queryParse":["q=a%20b"]}` |
| `$range` | object; required: start, end; optional: step | collection | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Builds a bounded half-open numeric range with a nonzero step. | `{"$range":{"end":4,"start":1}}` |
| `$ratio` | object; required: value, total; optional: none | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns value divided by total rounded to 18 places. | `{"$ratio":{"total":4,"value":1}}` |
| `$reduce` | object; required: from, initial, with; optional: none | any | 6 | yes | O(n) in bounded input size | bounded result container and per-item evaluation state | one source value and active output-byte budget | Folds a bounded array with @item and @accumulator references. | `{"$reduce":{"from":[1,2],"initial":0,"with":{"$add":["@accumulator","@item"]}}}` |
| `$regexMatch` | object; required: pattern, value; optional: none | object | 3 | yes | O(pattern × text); pattern ≤ 4 KiB, text ≤ 1 MiB | bounded compiled-pattern cache; match result is bounded | 10,000 items or entries and active output-byte budget | Returns the first bounded regex match, its index, and numbered and named captures. | `{"$regexMatch":{"pattern":"(fle)(ktor)","value":"flektor"}}` |
| `$regexMatchAll` | object; required: value, pattern; optional: flags | collection | 6 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns bounded full regex matches using the deterministic regex engine. | `{"$regexMatchAll":{"pattern":"[0-9]","value":"a1b2"}}` |
| `$regexReplace` | object; required: value, pattern, replacement; optional: flags | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Replaces bounded regex matches with capture-group references. | `{"$regexReplace":{"pattern":"([0-9])","replacement":"x$1","value":"a1"}}` |
| `$regexSplit` | object; required: value, pattern; optional: flags, limit | collection | 6 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Splits text by bounded regex matches with a bounded result count. | `{"$regexSplit":{"pattern":",","value":"a,b"}}` |
| `$regexTest` | object; required: pattern, value; optional: none | boolean | 3 | yes | O(pattern × text); pattern ≤ 4 KiB, text ≤ 1 MiB | bounded compiled-pattern cache; match result is bounded | one JSON scalar | Tests bounded text against a linear-time regular expression. | `{"$regexTest":{"pattern":"^hello$","value":"hello"}}` |
| `$rename` | object; required: from, oldKey, newKey; optional: none | object | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Renames a top-level object key without mutating the input. | `{"$rename":{"from":{"a":1},"newKey":"b","oldKey":"a"}}` |
| `$repeat` | object; required: value, count; optional: none | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Repeats text a bounded number of times. | `{"$repeat":{"count":2,"value":"ab"}}` |
| `$replace` | array(3) | text | 2 | yes | O(n) | bounded result allocation | active output-byte budget | Replaces each occurrence of a search string in a display value. | `{"$replace":["a-b","-","_"]}` |
| `$reverse` | unary | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns an array with its items in reverse order. | `{"$reverse":[[1,2]]}` |
| `$right` | array(2) | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Returns the last count Unicode scalar values from a string. | `{"$right":["Flektor",3]}` |
| `$rightBytes` | array(2) | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Returns a UTF-8 string suffix by byte count at a character boundary. | `{"$rightBytes":["Flektor",3]}` |
| `$round` | object; required: value; optional: scale, mode | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Rounds an exact decimal number at the requested scale and mode. | `{"$round":{"mode":"HALF_EVEN","scale":1,"value":1.25}}` |
| `$set` | object; required: from, path, value; optional: none | object | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns an immutable object with one bounded path replaced or created. | `{"$set":{"from":{"a":1},"path":"b","value":2}}` |
| `$sha256` | unary | text | 2 | yes | O(n) | canonical byte buffer and bounded digest result | active output-byte budget | Returns the SHA-256 digest of a canonical JSON value. | `{"$sha256":[{"a":1}]}` |
| `$sha3_256` | unary | text | 3 | yes | O(n) | canonical byte buffer and bounded digest result | active output-byte budget | Returns the SHA3-256 digest of canonical JSON bytes. | `{"$sha3_256":[{"a":1}]}` |
| `$sha512` | unary | text | 3 | yes | O(n) | canonical byte buffer and bounded digest result | active output-byte budget | Returns the SHA-512 digest of canonical JSON bytes. | `{"$sha512":[{"a":1}]}` |
| `$shiftLeft` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Shifts a signed 64-bit integer left by 0 through 63 bits. | `{"$shiftLeft":[2,3]}` |
| `$shiftRight` | array(2) | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Arithmetic-shifts a signed 64-bit integer right by 0 through 63 bits. | `{"$shiftRight":[16,2]}` |
| `$sign` | unary | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Returns -1, 0, or 1 according to the sign of a number. | `{"$sign":[-4]}` |
| `$slice` | object; required: from; optional: start, offset, count | collection | 2 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns a bounded slice of a collection. | `{"$slice":{"count":1,"from":[1,2,3],"start":1}}` |
| `$slugify` | unary | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Builds an ASCII slug using pinned NFKD normalization tables. | `{"$slugify":["Hello World"]}` |
| `$some` | object; required: from, where; optional: none | boolean | 3 | yes | O(n) | no result buffer | one JSON scalar | Returns true when an item matches, stopping at the first match. | `{"$some":{"from":[1,2],"where":{"$eq":["@item",2]}}}` |
| `$sort` | object; required: from; optional: by, order | collection | 2 | yes | O(n log n) | scratch vector and bounded result array; no per-key allocation | 10,000 items or entries and active output-byte budget | Stably sorts a collection by typed JSON order or one or more paths. | `{"$sort":{"from":[3,1,2],"order":"ASC"}}` |
| `$sortBy` | object; required: from, by; optional: none | collection | 3 | yes | O(n log n) | scratch vector and bounded result array; no per-key allocation | 10,000 items or entries and active output-byte budget | Stable-sorts items by typed multi-key paths, directions, and null placement. | `{"$sortBy":{"by":[{"nulls":"last","order":"asc","path":"n"}],"from":[{"n":2},{"n":1}]}}` |
| `$split` | object; required: value, separator; optional: limit | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Splits text on a literal separator into a bounded array. | `{"$split":{"separator":",","value":"a,b"}}` |
| `$sqrt` | unary | number | 6 | yes | O(n) | bounded result allocation | one JSON scalar | Returns a non-negative square root rounded to 18 decimal places. | `{"$sqrt":[4]}` |
| `$startOfMonth` | object; required: value; optional: none | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Returns the first calendar day of the input month as YYYY-MM-DD. | `{"$startOfMonth":{"value":"2024-02-18"}}` |
| `$startsWith` | array(2) | boolean | 3 | yes | O(n) | no result buffer | one JSON scalar | Checks whether a string starts with a prefix. | `{"$startsWith":["flektor","fle"]}` |
| `$stddev` | object; required: from; optional: none | number | 6 | yes | O(n) in bounded input size | bounded numeric scratch vector and one result value | one JSON scalar | Returns population standard deviation rounded to 18 decimal places. | `{"$stddev":{"from":[1,3]}}` |
| `$sub` | array(2) | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Subtracts exact decimal numbers with checked overflow. | `{"$sub":[3,1]}` |
| `$substring` | object; required: value, start; optional: count | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Returns a bounded substring by Unicode scalar indices. | `{"$substring":{"count":3,"start":1,"value":"Flektor"}}` |
| `$substringBytes` | object; required: value, start; optional: count | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Returns a UTF-8 substring by byte indices at character boundaries. | `{"$substringBytes":{"count":3,"start":1,"value":"Flektor"}}` |
| `$sum` | object, array, reference, or dynamic expression; object fields: required from; optional where, select | number | 2 | yes | O(n) | bounded result allocation | one JSON scalar | Sums selected numeric values. | `{"$sum":{"from":[2,4]}}` |
| `$sumBy` | object; required: from, select; optional: where | number | 6 | yes | O(n) in bounded input size | bounded result allocation | one JSON scalar | Returns the exact sum of a projected numeric selection. | `{"$sumBy":{"from":[2,4],"select":"@item"}}` |
| `$switch` | object; required: value, cases; optional: default | any | 6 | yes | O(n) in bounded input size | bounded result allocation | one source value and active output-byte budget | Selects the first case whose value is canonically equal to the input. | `{"$switch":{"cases":[{"then":"two","when":2}],"default":"other","value":2}}` |
| `$take` | object; required: from, count; optional: none | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns at most count leading items from an array. | `{"$take":{"count":2,"from":[1,2,3]}}` |
| `$template` | object; required: template, values; optional: escape, defaults | text | 6 | yes | O(1) | bounded compiled placeholder plan and output buffer | active output-byte budget | Substitutes bounded object paths into a pre-parsed template. | `{"$template":{"template":"Hello {{name}}","values":{"name":"Ada"}}}` |
| `$timeAdd` | object; required: value, duration; optional: zone | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Adds an ISO 8601 duration using calendar units in a named zone and elapsed clock units; week durations stand alone. | `{"$timeAdd":{"duration":"P1M","value":"2025-01-31T12:00:00Z"}}` |
| `$timeBetween` | object; required: value, start, end; optional: none | boolean | 5 | yes | O(1) | no result buffer | one JSON scalar | Tests whether an RFC 3339 instant is within inclusive bounds. | `{"$timeBetween":{"end":"2025-01-03T00:00:00Z","start":"2025-01-01T00:00:00Z","value":"2025-01-02T00:00:00Z"}}` |
| `$timeCompare` | object; required: left, right; optional: none | number | 5 | yes | O(1) | no result buffer | one JSON scalar | Compares two RFC 3339 instants and returns -1, 0, or 1. | `{"$timeCompare":{"left":"2025-01-01T00:00:00Z","right":"2025-01-02T00:00:00Z"}}` |
| `$timeDiff` | object; required: from, to; optional: unit | number | 5 | yes | O(1) | no result buffer | one JSON scalar | Returns a signed elapsed instant difference, truncated toward zero in the selected unit. | `{"$timeDiff":{"from":"2025-01-01T00:00:00Z","to":"2025-01-01T00:00:02Z"}}` |
| `$timeFormat` | object; required: value, format; optional: zone | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Formats an RFC 3339 instant with one of the documented date-time patterns. | `{"$timeFormat":{"format":"YYYY-MM-DDTHH:mm:ssZ","value":"2025-01-02T03:04:05Z"}}` |
| `$timeParse` | object; required: value; optional: format, zone | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Parses RFC 3339 or a documented date-time pattern and returns a UTC RFC 3339 instant. | `{"$timeParse":{"value":"2025-01-02T03:04:05Z"}}` |
| `$timeToEpoch` | object; required: value; optional: unit | number | 5 | yes | O(1) | no result buffer | one JSON scalar | Converts an RFC 3339 instant to checked Unix seconds or milliseconds, truncated toward zero. | `{"$timeToEpoch":{"value":"1970-01-01T00:00:01Z"}}` |
| `$timeTruncate` | object; required: value, unit; optional: zone | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Truncates an RFC 3339 instant to a calendar boundary and returns UTC. | `{"$timeTruncate":{"unit":"day","value":"2025-01-02T03:04:05Z"}}` |
| `$toDecimal` | unary | number | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Returns a value using the decimal numeric representation. | `{"$toDecimal":[1.25]}` |
| `$toInt` | unary | number | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Truncates a numeric value to a signed 64-bit integer. | `{"$toInt":[3.8]}` |
| `$toNumber` | unary | number | 2 | yes | O(1) | bounded result allocation | one JSON scalar | Converts a supported value to a floating-point number. | `{"$toNumber":["3.5"]}` |
| `$toString` | unary | text | 2 | yes | O(1) | bounded result allocation | active output-byte budget | Converts a value to its display string. | `{"$toString":[3]}` |
| `$toZone` | object; required: value, zone; optional: none | text | 5 | yes | O(1) | one bounded result value | active output-byte budget | Formats an RFC 3339 instant with the offset of a pinned IANA time zone. | `{"$toZone":{"value":"2025-01-01T00:00:00Z","zone":"America/New_York"}}` |
| `$trim` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Removes Unicode whitespace from both ends of a string. | `{"$trim":["  text  "]}` |
| `$trimEnd` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Removes Unicode whitespace from the end of a string. | `{"$trimEnd":["text  "]}` |
| `$trimStart` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Removes Unicode whitespace from the start of a string. | `{"$trimStart":["  text"]}` |
| `$trunc` | object; required: value; optional: scale | number | 3 | yes | O(1) | one scalar result; integer arithmetic uses the stack-only path | one JSON scalar | Truncates an exact decimal number toward zero at the requested scale. | `{"$trunc":{"scale":1,"value":1.29}}` |
| `$truncate` | object; required: value, length; optional: suffix | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Truncates text to a Unicode-scalar length and appends a bounded suffix. | `{"$truncate":{"length":4,"value":"flektor"}}` |
| `$typeOf` | unary | text | 3 | yes | O(1) | bounded result allocation | active output-byte budget | Returns the JSON type name of a value. | `{"$typeOf":[null]}` |
| `$unflatten` | unary | object | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Builds nested objects from escaped JSON Pointer paths. | `{"$unflatten":[{"/a/b":1}]}` |
| `$union` | array(2) | collection | 6 | yes | expected O(n + m); canonical-value index | canonical-value index and bounded result array | 10,000 items or entries and active output-byte budget | Combines arrays while keeping first canonically unique occurrences. | `{"$union":[[1,2],[2,3]]}` |
| `$uniqueBy` | object; required: from, by; optional: none | collection | 6 | yes | O(n) in bounded input size | canonical-value index and bounded result array | 10,000 items or entries and active output-byte budget | Keeps the first item for each canonically unique projected key. | `{"$uniqueBy":{"by":"@item","from":[1,1,2]}}` |
| `$upper` | unary | text | 2 | yes | O(n) | bounded result allocation | active output-byte budget | Converts a value's display form to uppercase. | `{"$upper":["flektor"]}` |
| `$uriParse` | unary | object | 6 | yes | O(n) | bounded parser or formatter buffer and result value | 10,000 items or entries and active output-byte budget | Parses an absolute URI into normalized fields without credentials. | `{"$uriParse":["https://example.com/a"]}` |
| `$urlDecode` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Decodes RFC 3986 percent-encoded component text. | `{"$urlDecode":["hello%20world"]}` |
| `$urlDecodePath` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Decodes RFC 3986 path text while preserving slash separators. | `{"$urlDecodePath":["a%20b/c"]}` |
| `$urlEncode` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Encodes text as an RFC 3986 URI component. | `{"$urlEncode":["hello world"]}` |
| `$urlEncodePath` | unary | text | 3 | yes | O(n) | bounded result allocation | active output-byte budget | Encodes path text as RFC 3986 while preserving slash separators. | `{"$urlEncodePath":["a b/c"]}` |
| `$uuid` | array(0) | text | 3 | yes | O(1) | bounded result allocation | active output-byte budget | Returns a stable UUID derived from execution, node, and activation identity. | `{"$uuid":[]}` |
| `$uuidV5` | array(2) | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Returns the UUID version 5 for a namespace UUID and name. | `{"$uuidV5":["6ba7b810-9dad-11d1-80b4-00c04fd430c8","flektor"]}` |
| `$values` | unary | collection | 3 | yes | O(n) | bounded result allocation | 10,000 items or entries and active output-byte budget | Returns object values in canonical key order. | `{"$values":[{"a":1}]}` |
| `$variance` | object; required: from; optional: none | number | 6 | yes | O(n) in bounded input size | bounded numeric scratch vector and one result value | one JSON scalar | Returns population variance rounded to 18 decimal places. | `{"$variance":{"from":[1,3]}}` |
| `$weightedPick` | object; required: value, salt, choices; optional: none | any | 9 | yes | O(n) in bounded input size | canonical byte buffer, bounded choice scan, and selected value | one source value and active output-byte budget | Selects a value from bounded integer weights using a stable canonical key. | `{"$weightedPick":{"choices":[["12",80],["13",20]],"salt":"policy-7","value":"tenant-1"}}` |
| `$xmlParse` | unary | object | 6 | yes | O(n) | bounded parser or formatter buffer and result value | 10,000 items or entries and active output-byte budget | Parses a bounded XML element tree with DTDs and entity declarations disabled. | `{"$xmlParse":["<item>value</item>"]}` |
| `$xor` | array(2) | boolean | 6 | yes | O(n) in bounded input size | bounded result allocation | one JSON scalar | Returns true when exactly one input is truthy. | `{"$xor":[true,false]}` |
| `$xxhash` | unary | text | 6 | yes | O(n) | bounded result allocation | active output-byte budget | Returns lowercase xxHash64 hex for canonical JSON bytes with seed zero. | `{"$xxhash":["value"]}` |
| `$zip` | array(2) | collection | 6 | yes | O(n) in bounded input size | bounded result allocation | 10,000 items or entries and active output-byte budget | Pairs two arrays and truncates to the shorter input. | `{"$zip":[[1,2],["a"]]}` |

<!-- END GENERATED EXPRESSION CATALOG -->

`$sort` compares JSON values in this order: null, boolean, number, string, array, object. Numbers use
numeric value, strings use Unicode scalar order, arrays compare item by item, and objects compare
values by canonical key order. Sorting is stable. `by` accepts one path or an ordered array of path
entries; each entry can set `order` to `ASC` or `DESC` and `nulls` to `FIRST` or `LAST`.
