# Connector verification plans

[0.2.0 guide](../README.md) · 15 rows · source snapshot `3d247510ee7d`

[Definitions and providers](../../../../connectors) and [managed profile](../../../../apps/loopback/src/connector_profile.rs).
Counts are earlier library tests for contract / provider, excluding promotion suites. A zero
requires checking target selection. Named is the earlier TS managed path. In 0.2.0 all 15 names also have an [installation plan](registry-targets.md). For other routes install
the Rust provider or a neutral extension and connect the TS consumer to that Host. Repeat the same
workflow in Rust and TS. Require a typed unavailable result before invocation when absent. Use
[operation cases](operations.md) for per-operation input and effect checks. Never equate named
registration with authority to access the destination.

| Connector | Historical tests | Named | PR | Success fixture | Fault | Required observation |
| --- | --- | --- | --- | --- | --- | --- |
| cache | 24 / 10 | yes | 25A | Redis TLS, preseed key | advance TTL, invalidate while reading | no stale value after acknowledged delete |
| data-plane | 5 / 4 | no | 25B | CDC log and transactional destination | interrupt after committed load | checkpoint follows durable rows, quality failures identified |
| data-validation | 15 / 0 | yes | 25A | nested JSON schema | wrong leaf and oversized document | bounded diagnostic with path |
| dataframe | 7 / 4 | no | 25B | nullable typed batch | null projection and excess rows | schema stable, bounded memory |
| decision-table | 30 / 0 | yes | 25A | pinned ruleset and coverage tool | overlapping and unmatched inputs | exact match policy, reject missing version |
| docker | 5 / 21 | no | 25C | short disposable container | cancel after start | exit status captured, no leaked container |
| http | 10 / 71 | yes | 25A | loopback HTTP and GraphQL recorder | slow body and partial GraphQL response | respect cap, no implicit duplicate mutation |
| kubernetes | 0 / 0 | no | 25C | isolated namespace and short job | deadline while pending | job removed, final state recorded |
| messaging | 10 / 13 | no | 25B | two broker consumers | rebalance during partial publish | per-message status and safe repeated ACK |
| python | 3 / 21 | no | 25C | fixture interpreter | raise exception and exceed output budget | bounded sanitized error, child reaped |
| reconcile | 24 / 0 | no | 25A | duplicate ordered input keys | repeat with reordered keys | deterministic comparison with defined duplicate policy |
| s3 | 7 / 25 | no | 25B | temporary object bucket | truncate download, abort multipart | no invented bytes or abandoned upload |
| shell | 3 / 44 | no | 25C | fixed local child fixture | cancel blocked process | reap descendants and release pipes |
| sql | 8 / 6 | no | 25B | transactional database with nulls | fail second statement of batch | no partial commit, cursor closed |
| ssh | 0 / 0 | no | 25C | disposable SSH and SFTP server | interrupt transfer and remote command | no false completion or replay of unknown effect |
