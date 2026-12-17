# AUTH-01: Generated operation catalog and pattern examples

**Outcome:** Implemented.

**Context:** The previous TypeScript catalog covered 7 operations. The live operator descriptors export 22 core kinds; the connector catalog lists 24 operations across 15 packages. Every current descriptor supplies input and output schemas without starting a provider. Operation names and input shapes were therefore easy to get wrong, and a model had no authoritative place to learn them: FLEKTOR.ASSET:DECISION_TABLE, FLEKTOR.DATA:VALIDATE, and the SQL input (connectionProfile, statement, typed params) are all details that cannot be guessed.

**Decision:** **WP0 — inventory:** the private exporter reads 22 Core descriptors from the application registry and 24 connector descriptors from 15 packages. Each source supplies input/output schemas and an effect declaration; no provider is started. The connector operation set is checked against the versioned first-party inventory. **WP1 — format:** chose a new additive operation-catalog.json plus schemas/operation-catalog.schema.json, leaving operations.json in place. digest fingerprints the Rust wire projection under flektor.operation-catalog.v1; examplesDigest fingerprints operation examples and patterns separately. **WP2 — schema gaps:** no handwritten schema derivation was needed: all current descriptors expose schemas. The exporter fails on a missing input/output schema, effect declaration, or connector inventory entry. The DataFrame…

**Evidence:** Implemented 2026-11-22 (WPs 0–6). The generated catalog has 22 core and 24 connector operations. Adds no endpoint, control operation, or wire message.

**Consequences:** A new published contract file and a generated artifact; additive under feature 24. Moving an inline schema behind an accessor must not change the schema's content, which the generator test checks against the current value. Generation runs only in the generated-file workflow, not at runtime.

**Source:** [`docs/RFC/RFC-AUTH-01-generated-operation-catalog.md`](../../RFC/RFC-AUTH-01-generated-operation-catalog.md). **Related commit:** ["accc7ff2a6d1"](https://github.com/flektor-io/flektor/commit/accc7ff2a6d1b67bb4895b92fcfceb5007f81eb1).
