# CONN-06: Decision table condition expressiveness

**Outcome:** Implemented.

**Context:** Credit policies use scoring bands and eligibility tables: half-open ranges (18 <= age < 25), alternatives within one rule (product A or B), exclusions (not in a list), and list-valued attributes (the customer's segments contain a value). The flektor.decision-table/v1 evaluator allows exactly one operator per input in a rule, combines inputs with AND only, offers only a closed between, and supports only scalar column types. Each missing form multiplies rules or forces logic out of the table.

**Decision:** WP1-WP5 add up to eight ANDed operators per cell, cell negation with missing-input safeguards, up to 16 OR alternatives per rule, typed string/integer/boolean input arrays with containment, and parse-time limits for array items, alternatives, operators, and total cells. Existing scalar assets retain their input form and evaluation order. Array inputs are validated and sorted once per invocation, then containment uses binary search. The implementation adds no new error codes; invalid assets, type mismatches, and limit failures keep their existing classifications. The new source fixture exercises a half-open scoring band, negation, alternatives, and array membership. The generated operation-catalog example carries both the workflow pin and its…

**Evidence:** WP1-WP5 add up to eight ANDed operators per cell, cell negation with missing-input safeguards, up to 16 OR alternatives per rule, typed string/integer/boolean input arrays with containment, and parse-time limits for array items, alternatives, operators, and total cells. Existing scalar assets retain their input form and evaluation order. Array inputs are validated and sorted once per invocation, then containment uses binary search. The implementation adds no new error codes; invalid assets, type mismatches, and limit failures keep their existing classifications. The new source fixture exercises a half-open scoring band, negation, alternatives, and array membership. The generated operation-catalog example carries both…

**Consequences:** Additive within v1 before publication, recorded under feature 24. Existing assets parse and evaluate identically. Evaluation stays linear in the number of cells.

**Source:** [`docs/RFC/RFC-CONN-06-decision-table-conditions.md`](../../RFC/RFC-CONN-06-decision-table-conditions.md). **Related commit:** ["4c2c71165d37"](https://github.com/flektor-io/flektor/commit/4c2c71165d37b2d9dc14189db1809d58ec2aad65).
