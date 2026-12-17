# Data validation connector

## Overview

`flektor-data-validation` provides `FLEKTOR.DATA:VALIDATE`. It validates a JSON value against
exactly one inline `schema` or Host-resolved `schemaRef`. Inline validation is local and requires no
capability or schema registry. `schemaRef` uses the Host resource resolver and the package's
`schema.resolve` permission.

The connector shares the canonical public profile from `flektor-plugin-sdk` with workflow schema
validation. Its implementation is in `plugins/api/src/api/json_schema`, and consumers use that
owner directly. It implements Flektor JSON Schema Profile v2, a defined subset based on Draft
2020-12. This profile does not claim full Draft 2020-12 conformance and rejects every keyword or
format outside its supported set.

## Example

```json
{
  "id": "validateOrder",
  "operation": "FLEKTOR.DATA:VALIDATE",
  "input": {
    "schema": {
      "type": "object",
      "required": ["id"],
      "properties": {"id": {"type": "integer", "minimum": 1}}
    },
    "value": {"id": 7},
    "mode": "return"
  }
}
```

## Supported profile

The accepted keywords are `$schema`, `$defs`, `$ref`, `type`, `properties`, `patternProperties`,
`propertyNames`, `required`, `dependentRequired`, `additionalProperties`, `items`, `prefixItems`,
`contains`, `minContains`, `maxContains`, `minItems`, `maxItems`, `uniqueItems`, `enum`, `const`,
`not`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, `minLength`,
`maxLength`, `pattern`, `format`, `contentEncoding`, `minProperties`, `maxProperties`, `if`, `then`,
`else`, `oneOf`, `anyOf`, `allOf`, and `default`. `contentEncoding` is annotation only; this
validator does not decode or validate the instance string.

`$ref` resolves only local JSON Pointers under `#/$defs/`; remote and root references are rejected.
Recursive local references are bounded by the configured reference-depth limit. `format` validates
`date-time`, absolute `uri`, RFC 3339 `date`, RFC 9562 textual `uuid`, ASCII dot-atom `email`,
strict dotted-quad `ipv4`, and RFC 4291 `ipv6` values. The email validator accepts LDH hostname
labels, with limits of 64 bytes for the local part and 254 bytes for the whole address. IPv4
components reject leading zeros; IPv6 accepts compressed forms and an embedded IPv4 tail, but not
zone identifiers. Unknown formats return `unsupported_schema_format`, and unsupported keywords
return `unsupported_schema_keyword`.

Validation does not coerce input values. Convert values in a preceding `core.mapping` node so the
normalized result appears in the execution trace, then validate that output:

```json
{
  "id": "normalize",
  "operation": "core.mapping",
  "input": {
    "income": {"$toNumber": ["@node.fetch.output.body.income"]},
    "documentId": {"$toString": ["@node.fetch.output.body.documentId"]}
  }
}
```

Pass `@node.normalize.output` as `value` to `FLEKTOR.DATA:VALIDATE`. A failed conversion is a typed
expression error; a converted value that fails its schema follows the connector's `throw` or
`return` validation mode.

## Resource bounds and errors

Default limits are 1 MiB per schema, 64 nested schema levels, 16 reference levels, 256 properties,
128 enum values, 512 bytes per regular expression, 4 MiB per instance, 1,000,000 validation steps,
and 32 retained diagnostics. For `uniqueItems`, each array element consumes one validation step
and exact equality checks consume an additional step only for values in the same hash bucket;
hashes only narrow the candidates and never determine equality. Compiled validators are held in a
concurrent LRU cache capped at 128 entries. Patterns use `regex-lite`, a bounded linear-time engine with a smaller
syntax than Unicode-aware Rust `regex`; Unicode property escapes such as `\p{Letter}` are rejected
as `invalid_schema`. Invalid-pattern diagnostics retain their stable code and path. Validation
checks the invocation cancellation and deadline at entry
and during traversal.

Invalid schemas return `FLEKTOR.VALIDATION.SCHEMA_INVALID`; schema or instance resource bounds
return `FLEKTOR.VALIDATION.LIMIT_EXCEEDED`; invalid values return
`FLEKTOR.VALIDATION.FAILED`. In `throw` mode, invalid values produce the typed failure. In `return`
mode, they produce `valid: false`, preserve the first `error` message, include up to 32 entries in
`errors` (`pointer`, `rule`, and `detail`), and set `truncated` when more violations were found.
Schema compilation failures remain typed errors in both modes.

## Implementation and evidence

The connector configuration and error mapping are in
[`validation.rs`](../../connectors/data-validation/src/validation.rs); Host registration and
invocation control are in [`provider.rs`](../../connectors/data-validation/src/provider.rs).
The neutral compiler, evaluator, and size counter are in
[`plugins/api/src/api/json_schema`](../../plugins/api/src/api/json_schema/mod.rs). The profile corpus is in
[`plugins/api/tests/suite/flektor-profile-v2`](../../plugins/api/tests/suite/flektor-profile-v2),
and real Host scenarios are in
[`promotion.rs`](../../connectors/data-validation/tests/promotion.rs).

The provider requires no external network client. Its operator metadata requires no capability or
`schema_registry`; the package manifest declares `schema.resolve` only for Host references.

## First-party release package

The private package `flektor-connector-data-validation-provider` under
[`connectors/data-validation/provider`](../../connectors/data-validation/provider/Cargo.toml)
wraps the in-process connector in `flektor-data-validation-sidecar` for all six native targets, as
declared in [the v1 publication catalog](../../plugins/manager/publication-catalog.json). The
connector contract and handler remain in `flektor-connector-data-validation`; the wrapper owns only
generic sidecar startup and release metadata. The package matrix and release evidence are tracked in.
