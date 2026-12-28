# Runtime

`flektor-runtime` owns deterministic workflow transitions and durable execution coordination. It
uses application plans and neutral ports for effects; adapters and hosts provide concrete
implementations.

The runtime is a direct package owner used by Host and SDK composition. Its serialized state, replay order,
fencing, idempotency, cancellation, deadlines, and error classification are compatibility-sensitive.

Execution histories are capped at 50,000 timeline entries by default. The completion planner journals
one warning at 80%; a transition that would exceed the cap fails with `EXECUTION_HISTORY_LIMIT`
without truncating prior history. Long-lived workflows use `continue_as_new` and carry declared
state. Durable outbox age is observed independently: the Host warns at five minutes, pauses new
starts at 30 minutes, and resumes below five minutes while accepted obligations continue.

The optional `schedules-tz` feature enables IANA timezone support through `chrono-tz`. Without it,
UTC schedules remain valid and non-UTC schedules return the existing typed validation error. The
Rust SDK `graph` profile enables this feature to preserve its current schedule behavior.

Run its tests with:

```sh
cargo test -p flektor-runtime --all-features --locked
```

See [Core architecture](../README.md), [repository architecture](../../ARCHITECTURE.md),
[compatibility policy](../../docs/features/24-versioning-compatibility-and-contracts.md), and
[scripts](../../scripts/README.md).
