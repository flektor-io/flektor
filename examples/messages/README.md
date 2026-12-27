# Workflow message examples

The stable Rust and TypeScript examples connect to an authenticated Host that already has the
`messages-example` workflow suspended on its `wait` node. Set
`FLEKTOR_ENDPOINT`, `FLEKTOR_TOKEN`, `FLEKTOR_EXECUTION_ID`, and
`FLEKTOR_RUN_ID` before running it. Start an authenticated Host with the shared workflow registered
and an execution suspended at its `wait` node. For durable integration runs, configure PostgreSQL
and apply its migrations before starting the Host; stateless local Hosts keep execution state only
in memory.

The examples submit a status update, query the committed status and revision,
recover the update result, and send a signal that wakes the workflow.
