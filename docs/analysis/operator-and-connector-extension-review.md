# Operator and connector extension review

Reviewed on 2026-11-18 against commit `6af0e69c9f83`. This is a source review of the expression
operator library and of four connectors (HTTP, Cache, Messaging, SQL): what exists, what is declared
but not delivered, what is missing for general use, and what the design must guarantee for speed,
memory, and determinism. It also records four defects found while reading, three of them confirmed by
running the code. Priorities are reviewer estimates of what a library user will expect, not measured
demand. No benchmark was run.

## Scope and method

- **Read:** `engine/expressions/src/{catalog,operators,aggregate,resolve,numeric,math,env}.rs` and
  `plan/durable.rs`; `engine/domain/src/utils/consts.rs`; `connectors/{http,cache,messaging,sql}` and
  their providers; features 03, 15, 18-01, 18-05, 18-06, 18-18, and 24; the TypeScript expression
  builder in `sdk/typescript/packages/core/src/expressions.ts`; [PERF-01](../RFC/RFC-PERF-01-expression-hot-paths.md),
  [MATH-00](../RFC/RFC-MATH-00-decimal-math-engine.md), and
  [DUR-01](../RFC/RFC-DUR-01-connector-effect-safety.md).
- **Executed:** two throwaway programs outside the repository. One called `Expr::compile` and
  `evaluate` from `flektor-expressions` on constructed inputs; the other called the built TypeScript
  `expr` builder. Their inputs and outputs are in [Executed evidence](#executed-evidence). Nothing in
  the repository was modified.
- **Not done:** no benchmark, no web research, no run of any connector against a service.

## Summary

1. **The pure operator library is small and has correctness gaps.** It has 43 operators. Dates are
   calendar days only, text has no split, trim, substring, or regex, and numbers have no scalar
   arithmetic or rounding outside the formula string. Each missing family is listed with its cost model.
2. **Four defects should be fixed before the library grows** (see [Defects](#defects-in-the-current-evaluator)):
   an operator re-resolves already evaluated data, so a string such as `"@event.secret"` that arrives
   in a payload is read as a reference; `$sort` orders numbers as text and ignores `by`; the TypeScript
   builder emits operator shapes the engine rejects; and there is no global evaluation budget.
3. **The evaluator is an interpreter with string dispatch.** Adding sixty operators to the present
   `match operator { "$name" => ... }` chain, with a heap `String` per plan node and a second pass over
   already evaluated arguments, would make every expression slower. An operator identifier resolved at
   compile time and one evaluation per argument are prerequisites.
4. **HTTP declares more than it delivers.** `pagination`, `cookies`, `bodyEncoding`, and the `inline`
   and `artifact` response modes appear in the contract and schema but not in the reference provider;
   non-string query values are dropped silently; and bodies that are not UTF-8 JSON are converted
   lossily to text.
5. **The other three connectors have bounded, correct cores and clear gaps.** Cache has no counters or
   batch operations; Messaging accepts four fixed headers and numeric-IP brokers only; SQL requires a
   TLS certificate with an IP subject alternative name and has no multi-statement transaction.

## Current library

The catalog ([`catalog.rs`](../../engine/core/src/expressions/catalog.rs), `CATALOG_VERSION = 2`) lists 43
operators:

| Family | Operators |
| --- | --- |
| Logic and comparison | `$all`, `$any`, `$not`, `$eq`, `$neq`, `$gt`, `$gte`, `$lt`, `$lte`, `$if`, `$coalesce` |
| Conversion | `$toNumber`, `$toInt`, `$toDecimal`, `$toString` |
| Text | `$concat`, `$join`, `$upper`, `$lower`, `$replace`, `$contains` |
| Dates | `$now`, `$dateParse`, `$dateFormat`, `$dateAddDays`, `$dateCompare` |
| Collections | `$filter`, `$find`, `$map`, `$sort`, `$distinct`, `$slice`, `$merge`, `$pick`, `$x` |
| Aggregates | `$count`, `$length`, `$sum`, `$avg`, `$min`, `$max` |
| Hash and math | `$sha256`, `$math` |

Facts that shape the design:

- Dates are tagged objects (`{"__flektor_date": "YYYY-MM-DD"}`) in three formats (`YYYY-MM-DD`,
  `DD/MM/YYYY`, `YYYYMMDD`). `$now` returns an RFC 3339 string that no date operator accepts.
- Numbers carry an exact `Numeric` (`i128` integer or decimal with scale) only for aggregates and
  comparison. `$math` is `f64`.
- Item iteration is bounded by `MAX_ARRAY_ITEMS = 10,000` per operator, and nesting by `MAX_DEPTH = 64`.
  Among the operators read, only `$join` has an explicit output bound
  (`MAX_JOIN_OUTPUT_BYTES = 64 KiB`).
- `serde_json::Value` without `preserve_order` keeps object keys sorted, so object iteration order is
  deterministic.
- A compiled plan records an engine semantics version
  ([`ExprPlan.semantics`](../../engine/core/src/expressions/plan/durable.rs)), which is the mechanism for
  changing behavior without altering executions that already recorded results.
- `PERF-01` made `$distinct` expected linear and `$sort` compute each key once. Both are in place.

## Defects in the current evaluator

### D1. An operator re-resolves data it just evaluated (confirmed)

`ExprPlan::evaluate_operator_plan` evaluates the operator's argument into an owned `Value`, then calls
`OperatorEvaluator::evaluate_operator(operator, &raw, ...)`, which calls `resolve_owned_at` on each
element of that value. A string that came from data and starts with `@`, or an object shaped like
`{"$upper": ...}`, is therefore interpreted a second time.

With `event = {"name": "@event.secret", "secret": "TOPSECRET", "obj": {"$upper": "x"}}`:

- `{"$concat": ["@event.name"]}` returns `"TOPSECRET"`, not `"@event.secret"`.
- `{"$upper": "@event.name"}` returns `"TOPSECRET"`.
- `{"$toString": "@event.obj"}` returns `"X"`.

Impact: untrusted payload text can read other fields of the environment and run operators, within the
depth and item limits. Whether secret handles resolve here depends on `SecretMode`, which this review
did not trace. It also makes results depend on whether a value arrived as literal or as data. Fixing it
changes results for plans that rely on the accident. The owner decided on 2026-11-18 to apply the fix
directly, because Flektor 1.0 is not published, and to record it as a finding here and in
[EXPR-00](../RFC/RFC-EXPR-00-evaluator-correctness-and-architecture.md). Treat it as a security finding
for the owners.

### D2. `$sort` orders by canonical text and ignores `by` (confirmed)

`$sort` calls `sort_by_cached_key(|item| canonicalize_json(item).to_string())`. The catalog declares an
optional `by`, but the implementation never reads it. `{"$sort": {"from": [3, 1, 2]}}` is fine, but
`[9, 10, 2]` returns `[10, 2, 9]` ascending and `[9, 2, 10]` descending: numbers are ordered as text.

### D3. The TypeScript builder emits shapes the engine rejects (confirmed)

`expr.sort`, `expr.pick`, `expr.slice`, `expr.math`, `expr.filter`, `expr.map`, and `expr.find` build
`{"$name": [args...]}`, while the engine requires an object form (`{"from": ..., "where": ...}`,
`{"formula": ...}`). All seven compile without error and fail when evaluated
(`NotACollection`, "requires an object with ..."). The same expression in object form evaluates
correctly. The builder also has no `$join`, `$now`, or any date operator. Offline validation
(`preflight`) is structural and does not catch this.

### D4. No global evaluation budget

Each operator bounds its own item count, but nesting multiplies: a `$map` whose predicate contains a
`$filter` over a 10,000-item array performs up to 10^8 predicate evaluations inside depth 64. No fuel
counter spans one evaluation. Adding higher-order operators without one widens the exposure.

## Evaluator architecture

Costs visible in the code today:

- **String dispatch.** `PlanNode::Operator { name: String, argument: Box<PlanNode> }`. Evaluation matches
  the name against a chain of string literals, once in `evaluate_operator_plan` and again in
  `evaluate_operator_at`, which also lowercases the name on every call
  (`normalize_dsl_operator` allocates when the name has an uppercase letter).
- **Two passes per call and owned values everywhere.** The plan path evaluates the argument to an owned
  `Value` (cloning referenced subtrees), then each operator allocates a `Vec<Value>` of re-resolved
  arguments. Text operators call `value_to_display`, which allocates a `String` even for a string input.
- **Interpreter shape.** Operators accept the raw JSON argument, so a compiled plan still dispatches by
  inspecting JSON at run time.

Prerequisites before adding operators (an expression-evaluator RFC, `EXPR-00`):

1. Resolve the operator to a small enum at compile time. Check arity, argument kinds, and required
   fields there, so type errors surface at registration instead of at run time.
2. Evaluate each argument once and pass `&[Cow<Value>]` or typed arguments to the operator, borrowing
   references from the environment instead of cloning them.
3. Take string arguments as `&str` and return `Cow<str>` where the result can borrow.
4. Mark operators pure and fold calls whose arguments are all literals at compile time; hold compiled
   regexes, templates, and parsed formats in the plan.
5. Add one evaluation fuel counter to `Env` (steps and bytes), checked inside iterating operators,
   and one output-size check that runs before allocation in every producing operator.
6. Apply the D1 and D2 fixes directly (1.0 is unpublished). If a release ships first, gate them behind
   an expression semantics level recorded in the pin.

Targets for the benchmark lanes (PERF-00 convention, recorded not gated): zero allocations for a scalar
operator whose inputs are borrowed; at most one allocation for an operator that builds a result; an
expression with only literal arguments folds to a literal.

## Design rules for new operators

- **Deterministic.** No locale, no `f64` where exact decimal is available, no platform math library, no
  hash-map iteration order in results, and stable sorts. Randomness and identifiers derive from the
  execution identity already exposed to expressions, never from the operating system.
- **Pinned data.** Unicode case mapping and normalization depend on the toolchain's tables, and time
  zones depend on a database. Both are part of observable behavior: pin the versions, and cover them
  with test vectors so a toolchain or database update that changes a result is caught.
- **Bounded.** Every operator that can grow its output (padding, repetition, range, flatten, template,
  regex replace, split) checks the final size from its inputs before allocating, against a shared
  limit aligned with the state-value limits in `consts.rs`.
- **Linear or better where possible.** Hash-based set operations and grouping are expected `O(n + m)`;
  sorting is `O(n log n)` with a typed comparator and no per-key allocation; selection statistics use
  selection, not a full sort.
- **Errors without values.** Messages never include operand text, as the error-message scanner requires.
- **Additive.** New operators add to the catalog and raise `CATALOG_VERSION`; they never change an
  existing operator's result except under a new semantics version.

## Operator gaps by family

Tier 1 is needed by most workflows, tier 2 by many, tier 3 by specialized uses. `n` is input size,
`m` a second input size, and `k` the output size.

### Logic and type tests

| Operator | Meaning | Cost | Tier |
| --- | --- | --- | --- |
| `$in` | Membership of a value in an array or object keys | `O(n)`, hash form `O(1)` after indexing | 1 |
| `$between` | Inclusive range test on numbers, decimals, strings, dates | `O(1)` | 1 |
| `$isNull`, `$isEmpty`, `$isNumber`, `$isString`, `$isBool`, `$isArray`, `$isObject`, `$typeOf` | Type and emptiness tests | `O(1)` | 1 |
| `$switch` | Value matched against literal cases with a default | `O(cases)`, indexed when literal | 2 |
| `$xor`, `$default` | Exclusive or; first non-null without the empty-string rule of `$coalesce` | `O(1)` | 3 |

### Numeric

Complements [MATH-00](../RFC/RFC-MATH-00-decimal-math-engine.md): scalar operators avoid parsing a formula
string for the common case, and share its decimal core.

| Operator | Meaning | Notes | Tier |
| --- | --- | --- | --- |
| `$add`, `$sub`, `$mul`, `$div`, `$mod`, `$neg`, `$abs`, `$sign` | Exact arithmetic | Checked overflow, no allocation on the 128-bit path | 1 |
| `$round`, `$floor`, `$ceil`, `$trunc` | Scale and rounding mode as arguments | Named modes from MATH-00 | 1 |
| `$min2`, `$max2`, `$clamp` | Scalar min, max, clamp | `O(1)` | 1 |
| `$pow`, `$sqrt` | Power and root | Bounded exponent and precision | 2 |
| `$formatNumber`, `$parseNumber` | Fixed separators and decimals, no locale tables | `O(len)` | 2 |
| `$percent`, `$ratio` | Percentage and ratio with explicit rounding | `O(1)` | 2 |
| `$gcd`, `$lcm`, bitwise operators | Integer utilities | `O(log n)` | 3 |

### Text

| Operator | Meaning | Cost | Tier |
| --- | --- | --- | --- |
| `$substring`, `$left`, `$right` | By character index or byte index, stated in the name | `O(k)`, byte form `O(1)` indexing | 1 |
| `$trim`, `$trimStart`, `$trimEnd` | Unicode whitespace | `O(n)` borrowed result | 1 |
| `$split` | Separator and optional limit | `O(n)`, output bound checked first | 1 |
| `$startsWith`, `$endsWith`, `$indexOf` | Search | `O(n)` with the standard two-way search | 1 |
| `$padStart`, `$padEnd`, `$repeat` | Fill | Size checked before allocation | 2 |
| `$length` by characters, bytes, or graphemes | Count | `O(n)` | 2 |
| `$normalize` (NFC, NFKC) | Unicode normalization | Needs normalization tables | 2 |
| `$mask` | Partial masking of an identifier | `O(n)` | 2 |
| `$template` | `{{path}}` substitution from an object, with no logic or loops | `O(len)`, parsed once into the plan | 2 |
| `$capitalize`, `$slugify`, `$truncate` | Convenience forms | `O(n)` | 3 |

### Regular expressions

Use a linear-time engine so patterns cannot cause catastrophic backtracking, with a compile size limit
and no backreferences or lookaround. A pattern that is a literal compiles once, when the plan is built.
A dynamic pattern goes through a small bounded cache with a pattern length limit.

| Operator | Meaning | Tier |
| --- | --- | --- |
| `$regexTest` | Boolean match | 1 |
| `$regexMatch` | First match with capture groups | 1 |
| `$regexMatchAll` | All matches with a hard count limit | 2 |
| `$regexReplace` | Replacement with group references | 2 |
| `$regexSplit` | Split by pattern | 3 |

### Encoding and parsing

| Operator | Meaning | Tier |
| --- | --- | --- |
| `$base64Encode`, `$base64Decode` (standard and URL-safe, with or without padding) | Binary-safe encoding | 1 |
| `$hexEncode`, `$hexDecode` | Hex | 1 |
| `$urlEncode`, `$urlDecode` (component and path) | Percent encoding | 1 |
| `$jsonParse`, `$jsonStringify` | Bounded depth and size; canonical output | 1 |
| `$queryParse`, `$queryBuild`, `$uriParse` | Query strings and URIs | 2 |
| `$csvParse`, `$csvFormat` | Small inline tables with row and byte limits | 3 |
| XML to JSON | Parser with entity and depth limits | 3 |

### Hashing, signing, identifiers

| Operator | Meaning | Tier |
| --- | --- | --- |
| `$sha512`, `$sha3_256`, `$blake3` | Digest of canonical bytes | 1 |
| `$hmac` | `sha256` or `sha512` with a key from `@secret` | 1 |
| `$hashBucket` | Stable bucket from a key, salt, and bucket count; unbiased reduction | 1 |
| `$uuid` | Identifier derived from execution, node, and attempt, stable across replay | 1 |
| `$uuidV5` | Namespaced deterministic identifier | 2 |
| `$crc32`, `$xxhash` | Non-cryptographic checksums | 2 |
| `$sha1`, `$md5` | Excluded by owner decision (2026-11-18); interoperate through a host operator | not planned |
| `$constantTimeEq` | Equal-length byte comparison | 2 |

`$hmac` reads its key through the existing `@secret` reference, so redaction and `SecretMode` rules
apply; its design must state that the output is not itself redacted unless the caller marks it.

### Date and time

Today there is a calendar-day type and an RFC 3339 `$now`, with no operator between them. A complete
family needs an instant type, durations, and time zones.

| Operator | Meaning | Tier |
| --- | --- | --- |
| `$timeParse`, `$timeFormat` | RFC 3339 and a documented set of patterns, with an explicit offset | 1 |
| `$timeAdd`, `$timeDiff` | Add or subtract a duration; difference in a unit | 1 |
| `$timeCompare`, `$timeBetween` | Ordering | 1 |
| `$timeTruncate` | To second, minute, hour, day, week, month, year | 1 |
| `$dateAddMonths`, `$dateAddYears`, `$dateDiff` | Calendar arithmetic with end-of-month clamping | 1 |
| `$startOfMonth`, `$endOfMonth`, `$dayOfWeek`, `$isoWeek`, `$daysInMonth`, `$isLeapYear` | Calendar queries | 2 |
| `$toZone` | Conversion with an IANA zone name | 2 |
| `$durationParse`, `$durationFormat` | ISO 8601 durations | 2 |
| `$addBusinessDays` | Weekend and an explicit holiday list given as input | 2 |
| `$epoch` conversions | Seconds and milliseconds | 2 |

Design points: instants stay RFC 3339 strings, the form `$now` already returns and execution fields
already use, so no operator needs a tagged object and no allocation of a map per value; the existing
tagged date stays accepted. Zone conversion needs a pinned time zone database whose version belongs to
the semantics version. The lock file already holds `chrono`, `chrono-tz`, and `jiff`, so this review did
not identify a new dependency; choosing one is a work package.

### Collections

| Operator | Meaning | Cost | Tier |
| --- | --- | --- | --- |
| `$sort` corrected, `$sortBy` | Typed total order across JSON types, multiple keys, direction and null placement, stable | `O(n log n)`, no per-key allocation | 1 |
| `$first`, `$last`, `$nth`, `$take`, `$drop`, `$reverse` | Positional access | `O(1)` to `O(k)` | 1 |
| `$includes`, `$indexOf` for arrays | Array membership (`$contains` is text only) | `O(n)` | 1 |
| `$some`, `$every` | Short-circuiting predicates | `O(n)` | 1 |
| `$concatArrays`, `$flatten`, `$flatMap` | Combine and flatten with depth and size limits | `O(k)` | 1 |
| `$groupBy`, `$countBy`, `$keyBy` | Hash grouping on canonical keys; exact equality inside a bucket | expected `O(n)` | 1 |
| `$union`, `$intersect`, `$difference` | Set operations | expected `O(n + m)` | 2 |
| `$uniqueBy`, `$partition`, `$chunk`, `$zip`, `$range` | Utilities with size checks | `O(n)` | 2 |
| `$sumBy`, `$avgBy`, `$minBy`, `$maxBy` | Aggregates over a projected key, exact | `O(n)` | 2 |
| `$reduce` | Fold with a bounded step count | `O(n)` with fuel | 3 |

### Objects and paths

| Operator | Meaning | Tier |
| --- | --- | --- |
| `$get`, `$has` | Path access with a default | 1 |
| `$keys`, `$values`, `$entries`, `$fromEntries` | Conversion | 1 |
| `$omit`, `$set`, `$mergeDeep`, `$rename` | Immutable updates with depth and size limits | 2 |
| `$mapValues`, `$mapKeys` | Bounded higher-order transforms | 2 |
| `$flattenObject`, `$unflatten` | Dotted-path conversion | 3 |
| `$diff` | Structural difference | 3 |

### Statistics

| Operator | Meaning | Cost | Tier |
| --- | --- | --- | --- |
| `$median`, `$percentile` | Exact, with a defined interpolation rule | `O(n)` average by selection | 2 |
| `$variance`, `$stddev` | Single pass and numerically stable, on exact decimals | `O(n)` | 2 |
| `$mode` | Most frequent value, ties broken by canonical order | expected `O(n)` | 3 |
| `$cumulativeSum` | Running total | `O(n)` | 3 |

## HTTP

### Declared and delivered

| Field or feature | Contract | Reference provider |
| --- | --- | --- |
| `method`, `url`, `headers`, `body`, `timeoutMs`, `response.maxBytes` | yes | yes |
| OAuth2 `client_credentials` with secret handles and token cache | yes | yes |
| GraphQL (`FLEKTOR.HTTP:GRAPHQL`) | yes | yes |
| `query` | yes | string values only; other values are dropped without an error |
| `cookies` | yes | no code applies it |
| `bodyEncoding` | yes | ignored; a string body is sent raw and any other body as JSON |
| `response.mode` `inline`, `artifact` | yes (schema enum) | only `envelope` is normalized |
| `pagination` (`link_header`, `cursor`, `page_number`) | yes | no pagination code found in the provider |
| `followRedirects` | yes | fails closed with `FLEKTOR.HTTP.REDIRECTS_UNSUPPORTED` |
| `insecureSkipTlsVerify` | yes | fails closed, by policy |

The response body is decoded as JSON, and any other body becomes text through lossy UTF-8 conversion
([`transport.rs`](../../connectors/http/provider/src/provider/transport.rs), `decode_body`), so a
binary response is silently corrupted.

### Needed

- **Honest contract first.** Either implement each declared field or remove it from the schema and
  reject it at validation. Silent drops (`query`, `cookies`, `bodyEncoding`, response modes,
  `pagination`) are the highest-value fix because they produce wrong requests without an error.
- **Body and response handling.** Request encodings (`json`, `text`, `form`, `multipart`, `base64`) with
  streaming from an artifact; an explicit `response.as` of `json`, `text`, `bytes` (base64), or
  `artifact`; content-type and charset aware decoding; and a limit on request body size (this review
  found a response size limit but no request body limit).
- **Authentication.** Static bearer token, basic, and API key from a secret handle; AWS SigV4 (the S3
  provider already signs in its own crate, so a shared neutral signer is needed because connectors may
  not depend on each other); generic HMAC request signing; mutual TLS with a client certificate from a
  secret handle; and a JWT-bearer grant.
- **Redirects.** A bounded hop count with every hop re-authorized and re-pinned against egress policy,
  credentials stripped on a cross-origin hop, and a stated method rule.
- **Retry hints.** Surface `Retry-After` and `429` as a typed transient error that carries a delay, so
  the engine's retry policy can honor it.
- **Conditional and range requests.** `ETag` and `If-None-Match` with a defined `304` result, and byte
  ranges for resumable artifact downloads.
- **Pagination.** Implement the three declared strategies with their limits, and add offset and
  next-URL-in-body.
- **Per-destination limits.** Concurrency and rate per binding or origin, so several nodes cannot
  overwhelm one downstream; node-level flow control does not span nodes.
- **Observability.** Latency, bytes, status class, connection reuse, and pin-miss counters by binding.

### Efficiency

- `reqwest` is built with `json`, `stream`, `gzip`, and `rustls-no-provider` only (workspace
  `Cargo.toml`), so **HTTP/2 is not compiled in**. Enabling it, with ALPN, gives multiplexing over one
  connection per pinned address. Brotli and zstd decoding can follow if downstreams use them.
- `PinnedClientPool` keeps at most 64 clients with a 60-second TTL, one per authorized address set;
  building a client costs a TLS configuration, so measure hit rate and consider keying by origin with a
  shared connection pool.
- Read the body once into a bounded buffer; avoid the second copy when decoding JSON by parsing from the
  buffer, and stream to an artifact above a size threshold instead of buffering.
- Build the query string and headers into preallocated buffers; reject oversized URLs, header counts, and
  header bytes before sending.

## Cache

### Delivered

Operations `get`, `set`, `delete`, `exists`, `get_or_set`, `cache_aside`, and `cache`; Redis string keys
only; a versioned envelope (52-byte header with a SHA-256 digest of the value); gzip and base64 codecs;
one atomic `SET ... PX` per write; four single-key Lua scripts; per-binding connection and in-flight
limits; standalone and Redis Cluster topologies with per-node egress authorization
([feature 18-01](../features/18-01-cache.md),
[CONN-00](../RFC/RFC-CONN-00-redis-cluster-cache-provider.md)). Sentinel, replica reads, multi-key
operations, and pub/sub remain out of scope.

### Needed

| Operation | Purpose | Design note | Priority |
| --- | --- | --- | --- |
| `increment`, `decrement` with TTL on creation | Counters, quotas, breaker state | One atomic script; effect class `at_least_once` unless keyed; returns the new value | P2 |
| `set_if_absent` (explicit) | Lock-free claim and deduplication | `SET NX PX`; `get_or_set` covers the read side only | P2 |
| `compare_and_set` | Optimistic update by digest or version | Script on the envelope digest | P2 |
| `mget`, `mset`, `mdelete` | Fewer round trips | Pipeline with a count and byte bound; in cluster mode group by slot | P2 |
| `touch` / `expire`, `ttl` | Extend and inspect lifetime | One command | P3 |
| Tag or generation invalidation | Invalidate a group without scanning | Put a generation number in the key prefix, so invalidation is one write and no `SCAN` | P3 |
| Negative caching and stale-while-revalidate | Protect the origin | Store a miss marker with its own TTL; serve stale within a window | P3 |
| TTL jitter | Avoid synchronized expiry | Bounded random spread derived from the effect key, not the OS | P3 |
| Hash, set, sorted set, list | Structures | Out of scope until a use case needs one | P3 |

### Efficiency

- Every read and write hashes the value with SHA-256 for the envelope digest. That is a real cost on
  large values; record it in a benchmark lane, and consider a cheaper integrity check for values under
  a size threshold if the digest is not required for security.
- The `max_in_flight` semaphore bounds concurrency per binding; batch operations should count against it
  by message, not by call.
- A bounded in-process read cache in front of Redis would remove round trips for hot keys, at the cost
  of staleness rules the contract would need to state. Defer until measurements justify it.

## Messaging

### Delivered

`PUBLISH`, `CONSUME_WINDOW`, and `ACK` over Kafka only. Publish returns a receipt after broker
confirmation; consume leases messages with a bounded window; acknowledgment commits the contiguous
prefix per partition after the workflow result is durable; leases are process-local, so a restart
redelivers ([feature 18-18](../features/18-18-messaging.md)).

### Needed

- **Headers.** Only `source`, `subject`, `correlationid`, and `type` are accepted, and any `flektor-*`
  header is rejected. Application headers (trace context, tenant, message type, schema version) are
  routinely required. Allow a bounded set of user headers with size limits while keeping the reserved
  prefix.
- **Brokers by DNS name.** Bootstrap servers must be numeric IPs because egress is pinned to the
  address, which excludes managed Kafka services that publish DNS names and rotating addresses.
  Resolve and pin per connection, verify the certificate against the hostname, and keep
  every advertised broker authorized.
- **Batch publish.** One operation per message prevents producer batching. A `publish_batch` with a
  count and byte bound and one receipt per message would let the producer use its linger and batch
  settings; keep the per-message effect key.
- **Partitioning and keys.** Expose an explicit partition or partitioner choice beside the existing key.
- **More providers behind the same contracts.** AMQP 0-9-1 (acknowledgment and prefetch map to lease
  and window) and SQS (visibility timeout maps to lease; calls can be signed with the SigV4 support
  proposed for HTTP) first; NATS JetStream and Google Pub/Sub after. Each is a provider of
  `flektor.messaging.*.v1`, not a new package, so it does not trigger the connector growth gate.
- **Serialization.** Schema registry integration (Avro, Protobuf, JSON Schema) as an optional layer.
- **Dead-letter and retry topics, transactions, exactly-once producer.** Express dead-lettering as a
  workflow pattern first; Kafka transactions only if a use case needs them, because the engine already
  states that it makes no exactly-once claim.

### Efficiency

Producer batching, compression choice, and the in-flight byte bounds already in the binding
(`maxInFlight`, `maxInFlightBytes`) are the levers. Measure publish throughput per call versus per
batch before adding the batch operation, and keep the effect key as a header so consumers deduplicate.

## SQL

### Delivered

`QUERY` in a read-only transaction with row and byte limits; `EXECUTE` in one transaction; `BATCH` of up
to 1,000 parameter sets in one transaction; PostgreSQL only (the driver enum already names `mysql`,
`snowflake`, and `duckdb`, which fail with `DATA_UNSUPPORTED`); bound pools; typed parameters
(`null`, `boolean`, `integer`, `decimal`, `text`, `bytes`, `date`, `timestamp`, `json`); an optional
write ledger for retry safety ([feature 18-06](../features/18-06-sql.md)).

### Needed

- **TLS with managed databases.** The DSN must use `sslmode=verify-full` and the server certificate must
  contain the pinned IP address as a subject alternative name, because the provider connects to the
  authorized IP. Managed PostgreSQL services issue certificates for DNS names, so this requirement
  blocks them. The provider should connect to the pinned address and verify the certificate against the
  original host name.
- **Multi-statement transactions.** A single `EXECUTE` cannot read and then write in one transaction, so
  patterns such as claim-then-update and `SELECT ... FOR UPDATE` need a `TRANSACTION` operation: an
  ordered, bounded list of statements, with the result of one available to the next, one commit, and
  the existing isolation option.
- **Row-returning writes.** `INSERT ... RETURNING` and `UPDATE ... RETURNING` through `EXECUTE`, with the
  same row and byte limits as `QUERY`.
- **Types.** Add `uuid`, arrays, `time`, `timestamptz` with an explicit offset, and `interval`, and state
  how `numeric` and `bigint` return without losing precision (as strings or the decimal type).
- **Drivers.** A MySQL provider first, since its type is already in the contract; SQLite for embedded
  and test use after.
- **Replicas and failover.** Optional read profile for `QUERY`, with the staleness stated.
- **Per-operation timeout and cancellation override**, within the binding's maximum.

### Efficiency

Pool sizing and idle timeouts exist. Add a bounded prepared-statement cache per connection and measure
its effect, stream large results into an artifact (already supported), and report pool wait time and
statement latency by binding. Keep result rows as typed values until the output boundary to avoid
building a JSON tree per row.

## Suggested work and RFC map

| Work | Contents | Depends on |
| --- | --- | --- |
| [EXPR-00](../RFC/RFC-EXPR-00-evaluator-correctness-and-architecture.md) evaluator correctness and architecture | D1 to D4, operator identifiers, single evaluation, folding, fuel and output budgets, TypeScript builder parity and a shared generated operator list | none (fixes apply directly while 1.0 is unpublished) |
| [EXPR-01](../RFC/RFC-EXPR-01-pure-operator-library-tier-1.md) tier 1 pure operators | Logic and types, scalar numeric, text, regex, encoding, hash and HMAC, `$sort` family, collection and object basics | EXPR-00, MATH-00 |
| [EXPR-02](../RFC/RFC-EXPR-02-date-and-time-operators.md) date and time | Instants, durations, zones, calendar arithmetic | EXPR-00, a pinned time zone database |
| [EXPR-03](../RFC/RFC-EXPR-03-pure-operator-library-tier-2-and-3.md) tier 2 and 3 operators | Sets, statistics, templates, remaining text and objects | EXPR-01 |
| [CONN-01](../RFC/RFC-CONN-01-http-contract-completion.md) HTTP completion | Contract honesty, body and response handling, authentication modes, redirects, retry hints, HTTP/2 | DUR-01, a shared signer |
| [CONN-02](../RFC/RFC-CONN-02-cache-operations.md) cache operations | Counters, set-if-absent, compare-and-set, batch | CONN-00 for cluster behavior |
| [CONN-03](../RFC/RFC-CONN-03-messaging-extensions.md) messaging | Headers, DNS brokers, batch, partitioning, AMQP and SQS providers | CONN-01 SigV4 for SQS |
| [CONN-04](../RFC/RFC-CONN-04-sql-extensions.md) SQL | Hostname verification, `TRANSACTION`, `RETURNING`, types, MySQL | none |

EXPR-00 comes first because every later operator inherits its dispatch, budgets, and parity rules, and
because D1 is a security-relevant behavior change that needs the semantics version.

## Executed evidence

The probes used `flektor-expressions` through a path dependency in a scratch directory and the built
TypeScript SDK, and changed nothing in the repository.

Rust, `Expr::compile` then `evaluate` with `event = {"name": "@event.secret", "secret": "TOPSECRET",
"nums": [9, 10, 2], "obj": {"$upper": "x"}}`:

| Expression | Result |
| --- | --- |
| `{"$concat": ["@event.name"]}` | `"TOPSECRET"` |
| `{"$upper": "@event.name"}` | `"TOPSECRET"` |
| `{"$toString": "@event.obj"}` | `"X"` |
| `{"$sort": {"from": "@event.nums"}}` | `[10, 2, 9]` |
| `{"$sort": {"from": "@event.nums", "order": "DESC"}}` | `[9, 2, 10]` |

Rust, array-form expressions as the TypeScript builder emits them, all compiled and then failed on
evaluation: `$sort` (`NotACollection`), `$pick`, `$slice` (`NotACollection`), `$math`, `$filter`, and
`$map` ("requires an object with ..."). The object form of `$filter` returned the expected item.

TypeScript, `expr.sort`, `expr.pick`, `expr.slice`, `expr.math`, and `expr.filter` returned
`{"$sort":[...]}`, `{"$pick":[...]}`, `{"$slice":[...]}`, `{"$math":[...]}`, and `{"$filter":[...]}`.
The builder exposes 36 operators and none of `$join`, `$now`, or the date operators.

## Not established

- Whether `@secret` references resolve through D1, which depends on `SecretMode`.
- Any performance number. All efficiency statements are reasoning from the code and are to be tested by
  the benchmark lanes the RFCs would add.
- Real demand. Tiers are reviewer estimates.
- Dependency decisions (time zone database, regex, Unicode normalization, MySQL driver); each is a work
  package and must pass the dependency policy and the size budgets.
- Whether the TypeScript builder was meant to emit an array shorthand. The owner decided on 2026-11-18
  that the builder emits the object forms and the engine accepts one form.


## Sources

`engine/expressions/src/{catalog,operators,aggregate,resolve,numeric,math}.rs`,
`engine/expressions/src/plan/durable.rs`, `engine/domain/src/utils/consts.rs`,
`sdk/typescript/packages/core/src/expressions.ts`, `connectors/http/**`, `connectors/cache/**`,
`connectors/messaging/**`, `connectors/sql/**`, and features
[03](../features/03-values-types-and-serialization.md), [18-01](../features/18-01-cache.md),
[18-05](../features/18-05-http.md), [18-06](../features/18-06-sql.md),
[18-18](../features/18-18-messaging.md), and [24](../features/24-versioning-compatibility-and-contracts.md).
