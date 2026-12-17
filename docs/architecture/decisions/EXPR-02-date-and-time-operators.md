# EXPR-02: Date and time operators

**Outcome:** Implemented.

**Context:** Dates exist only as a tagged calendar day ({"__flektor_date": "YYYY-MM-DD"}) in three formats, with $dateAddDays and $dateCompare. $now returns an RFC 3339 string that no date operator accepts. There is no instant, no duration, no time zone, no calendar arithmetic beyond days, and no way to compare or format a timestamp.

**Decision:** The evaluator now has 24 date and time operators at catalog version 5. Instants normalize to UTC RFC 3339 strings; existing tagged-date outputs remain unchanged. ISO durations accept years, months, stand-alone weeks, days, and elapsed clock units; fractions are limited to seconds, and all arithmetic checks the 0000–9999 result range. Calendar months and days apply in the requested zone before elapsed clock units. DST gaps and overlaps fail with stable, redacted errors. Literal zone names are checked when a plan is registered. The parser, catalog, generated TypeScript descriptors, semantic version, feature documentation, benchmarks, and fuzz workflow are updated together. The TypeScript catalog generator emits five…

**Evidence:** On the local Apple Silicon release benchmark, the date-time lanes ran 1,000 iterations after 100 warmups. p50/p95 were 125/125 ns for parse, 125/125 ns for compare, 167/167 ns for format, 208/250 ns for add, and 167/667 ns for zone conversion. DHAT over 50 direct operator calls measured zero allocations for comparison and one 38-byte output allocation per call for each text result; no allocation remained live at process end. These are local measurements without a performance gate.

**Consequences:** Additive operators and catalog version bump; the tagged date and its operators are unchanged. A time zone database update can change results for future instants, so it ships only with a semantics level change under feature 24. Using strings for instants avoids a per-value map and keeps results readable in traces; the cost is a parse per operator call, which WP6 measures.

**Source:** [`docs/RFC/RFC-EXPR-02-date-and-time-operators.md`](../../RFC/RFC-EXPR-02-date-and-time-operators.md). **Related commit:** ["290977867895"](https://github.com/flektor-io/flektor/commit/290977867895f852fcba1dda6313860e8155f0bc).
