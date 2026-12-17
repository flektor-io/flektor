# CONN-04: SQL connector extensions

**Outcome:** Implemented.

**Context:** The SQL connector runs QUERY in a read-only transaction, EXECUTE in one transaction, and BATCH of up to 1,000 parameter sets, against PostgreSQL only. Four limits keep it from general use. The provider connects to the authorized IP address and requires the server certificate to carry that IP as a subject alternative name, which managed PostgreSQL services do not issue. A single EXECUTE cannot read and then write in one transaction. A write cannot return rows. And parameter types omit…

**Decision:** Implemented as of 2026-11-24. Owner decision recorded on 2026-11-18: the MySQL driver and read routing are both in scope.

**Evidence:** The MySQL promotion suite also passed independently, 5/5 tests. CI evidence for the closing source commit remains pending until CI reports a completed run for that SHA.

**Consequences:** The new operation, types, and fields are additive to the v1 capability contracts; follow feature 24. WP1 relaxes only the form of the identity check and keeps the strength of verification. A MySQL driver adds a dependency and artifacts for each target. The statement cache trades memory per connection for fewer parse round trips and is measured first.

**Source:** [`docs/RFC/RFC-CONN-04-sql-extensions.md`](../../RFC/RFC-CONN-04-sql-extensions.md). **Related commit:** ["a27ebbb7f432"](https://github.com/flektor-io/flektor/commit/a27ebbb7f43207692024ca31721081fb001cdc91).
