# AUTH-02: Per-operation authoring schema

**Outcome:** Implemented.

**Context:** In authoring.schema.json, a node's operation is {"type": "string"} (the kinds appear only in an x-flektor-operation-kinds annotation) and its input is {}. A validator or a constrained decoder that uses this schema cannot reject an unknown operation or an input of the wrong shape. The analysis showed a document with the wrong SQL input and invented references passing structural validation.

**Decision:** WP1: the operation-catalog generator now emits the additive authoring-operations.schema.json. Its 46 branches fix each catalog operation and bind its input schema. Input definitions are namespaced to preserve local references; missing schemas get a free-input marker and count. The current catalog has zero missing input schemas. The original authoring.schema.json is unchanged. WP2: @flektor-io/authoring exports buildAuthoringSchema with sorted subset selection, selected core-kind annotations, and deterministic JSON output. Compact UTF-8 sizes are 58,518 bytes for all 46 operations, 23,309 bytes for core.mapping, core.end, core.delay, and core.for_each, and 21,313 bytes for core.mapping and core.end. WP3: decoderCompatible removes local references and definitions. Schema nesting defaults to 64 levels and permits…

**Evidence:** Python generator tests: 3 passed. TypeScript schema tests: 5 passed, 446 assertions; the full authoring package suite passed with 14 tests and 612 assertions. Rust shared-output test: 1 passed. Package typecheck: passed. ./scripts/check.sh generated: passed for all generated surfaces before the final additive bundle schema update; ./scripts/check.sh generated --check --changed passed afterward for the affected scopes (api, contracts, operation-catalog, and their generated dependencies). ./scripts/check.sh contracts: contract bundle, 64 schemas and fixtures, 31 Python tests, one operator-identity test, and 11 ABI documentation tests passed. The TypeScript gate then stopped on the existing 711-line packages/authoring/src/validate.ts, above its 300-line limit; AUTH-02 does not…

**Consequences:** A new generated contract file; the existing schema and all validators are unchanged. The full derived schema is larger than the existing one, so consumers use the subset builder; WP2 records the sizes.

**Source:** [`docs/RFC/RFC-AUTH-02-per-operation-authoring-schema.md`](../../RFC/RFC-AUTH-02-per-operation-authoring-schema.md). **Related commit:** ["06ea1e7bfe4d"](https://github.com/flektor-io/flektor/commit/06ea1e7bfe4d8245abad7e694414762ec729b988).
