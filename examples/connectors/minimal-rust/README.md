# Your own operation (Rust)

A connector adds operations that a workflow can call. This one adds
`APP.SHIPPING:ESTIMATE_DELIVERY` and runs a workflow with it.

Copy this folder outside the repository, because Cargo treats it as part of the Flektor workspace,
and run:

```bash
cargo run
```

```text
Your order arrives in Madrid tomorrow.
```

The [connector guide](../../../docs/guides/write-a-connector.md) explains the next steps.
`scripts/internal/verify_quickstarts.py --languages rust --include-connectors` builds this project
outside the repository.
