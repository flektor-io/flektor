# EXPR-01: Pure operator library, tier 1

**Outcome:** Implemented.

**Context:** The catalog has 43 operators. This RFC adds the tier 1 families from the extension review: logic and type tests, scalar decimal arithmetic and rounding, text, linear-time regular expressions, encoding and parsing, hashing and HMAC, deterministic identifiers, and the collection and object basics, plus the corrected $sort family. Each operator states its cost, its allocation behavior, and its output bound.

**Decision:** Naming follows the existing camel case ($toInt, $dateAddDays). Argument forms follow the catalog shapes: Unary, FixedArray, or Object with required and optional fields. A wrong type is a validation error at registration when the type is statically known, and a typed, value-free error at run time otherwise.

**Evidence:** Implemented on 2026-11-22. Work packages WP1–WP10 are complete. Owner decision recorded on 2026-11-18: dynamic regex patterns are allowed, with a length limit and a bounded cache (WP4).

**Consequences:** Additive operators and a catalog version bump. The dependency additions (regex, and any not already used by flektor-expressions) must pass deny.toml, the MSRV check, and the size budgets, and the lite expression profile must stay unchanged unless an operator is explicitly added to it. Each operator's documentation states its time and allocation behavior, which WP10 verifies.

**Source:** [`docs/RFC/RFC-EXPR-01-pure-operator-library-tier-1.md`](../../RFC/RFC-EXPR-01-pure-operator-library-tier-1.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
