# EXPR-03: Pure operator library, tiers 2 and 3

**Outcome:** Implemented.

**Context:** This RFC collected the remaining families from the extension review: set operations, projected aggregates and statistics, templates, remaining text, numeric, object, and encoding operators, and the bounded fold. All were implemented under the cost and bound rules from EXPR-01.

**Decision:** Each work package is independent and ordered by expected use.

**Evidence:** Implemented (2026-11-22); WP1–WP10 are complete in the implementing commit. Owner decisions recorded on 2026-11-18: $sha1 and $md5 are excluded, and the bounded $reduce is included (WP8).

**Consequences:** Additive operators and catalog version bumps per delivered family. A dependency for normalization, graphemes, or XML must pass deny.toml, the MSRV check, and the size budgets, and must not enter the lite profile unless an operator is explicitly added to it.

**Source:** [`docs/RFC/RFC-EXPR-03-pure-operator-library-tier-2-and-3.md`](../../RFC/RFC-EXPR-03-pure-operator-library-tier-2-and-3.md). **Related commit:** ["273c9309f69f"](https://github.com/flektor-io/flektor/commit/273c9309f69f73252056f7063974ccec623e92c6).
