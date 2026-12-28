# User signup

A new user receives a verification link. The account is activated if the click arrives in time, and
expires if it does not.

[workflow.yaml](workflow.yaml) waits for the `email.verified` event with a `timeoutMs`. When the
time passes, only the edge `on: "timed_out"` runs.

## Run it

| Language | From | Command |
| --- | --- | --- |
| Rust | `rust` | `cargo run` |
| TypeScript | `typescript` ([setup](../README.md#run-from-a-checkout)) | `npm start` |

```text
verification link sent to ada@example.com
account user-9 activated
signup succeeded
```

Add `--ignore-email` (`cargo run -- --ignore-email` or `npm start -- --ignore-email`) to let the
time limit pass:

```text
verification link sent to ada@example.com
account user-9 expired, nobody clicked the link
signup succeeded
```
