# CONN-05: Validation profile formats and explicit conversion

**Outcome:** Implemented.

**Context:** Decision services validate data received from bureaus, models, and callers. Their schemas commonly use the date, uuid, email, ipv4, and ipv6 formats. The Flektor JSON Schema profile v2 accepts only date-time and uri; any other format fails schema compilation with unsupported_schema_format, so such a schema cannot be used at all.

**Decision:** The profile now supports date, uuid, email, ipv4, and ipv6. Validators are bounded, allocation-free checks and the email grammar enforces the documented ASCII, local-part, label, and total-address limits. Profile v2 now has 22 groups and 75 cases. The vendored Draft 2020-12 fixtures remain unchanged; its negative-format test excludes only the formats now supported by Flektor. The data-validation provider tests valid and invalid values for all five formats in both throw and return modes. Conversion remains an explicit workflow step before validation. WP0 confirmed the canonical authoring schema does not enumerate these formats and the operation catalog has no supported-format list to regenerate. No generated artifact…

**Evidence:** Schemas that failed to compile now compile; no previously valid schema changes meaning. Validation cost per string format is linear in its length and bounded by maxLength and the instance limit.

**Consequences:** Schemas that failed to compile now compile; no previously valid schema changes meaning. Validation cost per string format is linear in its length and bounded by maxLength and the instance limit.

**Source:** [`docs/RFC/RFC-CONN-05-validation-profile-formats.md`](../../RFC/RFC-CONN-05-validation-profile-formats.md). **Related commit:** ["afc716fdae46"](https://github.com/flektor-io/flektor/commit/afc716fdae46cc1a8848fd8b24d7553749386a18).
