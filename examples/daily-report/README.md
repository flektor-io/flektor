# Daily report

Summarizes the sales and sends the report every day at 08:00 UTC. The program also triggers one
report right away, so you can see it work.

[workflow.yaml](workflow.yaml) only describes the two steps. The schedule is created by the program.

## Run it

Schedules need PostgreSQL: [start the local database](../postgres/README.md) first.

| Language | From | Command |
| --- | --- | --- |
| Rust | `rust` | `cargo run` |
| TypeScript | `typescript` ([setup](../README.md#run-from-a-checkout)) | `npm start` |

```text
summarizing the sales of yesterday
sent to sales@example.com: 18 orders, 4250 in revenue
```

The schedule stays in the database. It fires again only while a program with these operations is
running.
