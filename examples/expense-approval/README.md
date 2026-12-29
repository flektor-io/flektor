# Expense approval

An expense waits for a manager. While it waits, the application asks for its status, marks it as
"in review", and finally approves it.

[workflow.yaml](workflow.yaml) declares what the application can ask or tell a running expense:

| Message | Kind | What it does |
| --- | --- | --- |
| `status` | Query | Reads the status without changing anything |
| `startReview` | Update | Changes the status and returns the new one |
| `approve` | Signal | Delivers the approval that the expense waits for |

## Run it

Updates and signals need PostgreSQL: [start the local database](../postgres/README.md) first.

| Language | From | Command |
| --- | --- | --- |
| Rust | `rust` | `cargo run` |
| TypeScript | `typescript` ([setup](../README.md#run-from-a-checkout)) | `npm start` |

```text
status: pending
status: in review
expense-7: 320 approved by grace
```

TypeScript prints the last line as the status and the output of the execution.
