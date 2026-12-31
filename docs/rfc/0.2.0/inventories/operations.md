# Operation scenarios

[0.2.0 guide](../README.md) · 48 rows · source snapshot `3d247510ee7d`

[Catalog](../../../../engine/core/resources/operation-catalog.json) is the source of examples,
limits and schemas. The route is the original inventory classification. Verify it on the candidate
with both SDKs. Host means require a Host for this scenario. A connector requires an installed
provider or registered extension. A selectable effect must be resolved from the listed input field
before retry. Run every example, remove a required key or use a wrong type, then run the specific
case. Compare canonical output and observed effect count. PR 17C owns kernel parity, 25A–D own
connector coverage and 21A owns state transitions.

| Operation | Route | Effect or selector | Required keys | Specific test |
| --- | --- | --- | --- | --- |
| FLEKTOR.ASSET:DECISION_TABLE | connector | pure | asset | missing pin and overlapping matches |
| FLEKTOR.CACHE:OPERATION | connector | by operation | — | TTL expiry and invalidation |
| FLEKTOR.DATA:FRAME | connector | at_least_once | source, output | reject excess rows before unbounded allocation |
| FLEKTOR.DATA:VALIDATE | connector | pure | value | nested path and byte limit |
| FLEKTOR.DATA_PLANE:CDC_WINDOW | connector | idempotent | subscriptionId, pipelineId, sourceProfile, shard, maxChanges | resume cursor after crash |
| FLEKTOR.DATA_PLANE:LOAD | connector | idempotent_by_key | batch, artifact, destination | duplicate after committed load |
| FLEKTOR.DATA_PLANE:QUALITY | connector | at_least_once | source | report failing quality rule |
| FLEKTOR.DOCKER:RUN | connector | at_least_once | image, memoryBytes, cpuNanoCpus, pidsLimit, writableBytes | cancel and remove container |
| FLEKTOR.HTTP:GRAPHQL | connector | by effectMode | endpoint, operationType | partial response with GraphQL errors |
| FLEKTOR.HTTP:REQUEST | connector | by effectMode | url, method | timeout and idempotent retry |
| FLEKTOR.KUBERNETES:RUN | connector | at_least_once | image, jobName, serviceAccountName | deadline removes job |
| FLEKTOR.MESSAGING:ACK | connector | idempotent | receipts | repeat ACK after restart |
| FLEKTOR.MESSAGING:CONSUME_WINDOW | connector | idempotent | subscription, maxMessages, maxBytes, maxWaitMs | rebalance and resume cursor |
| FLEKTOR.MESSAGING:PUBLISH | connector | at_least_once | resource, destination, payload | lost confirmation after publish |
| FLEKTOR.MESSAGING:PUBLISH_BATCH | connector | at_least_once | resource, messages | per-message partial delivery |
| FLEKTOR.PYTHON:RUN | connector | at_least_once | functionId | exception and bounded output |
| FLEKTOR.RECONCILE:COMPARE | connector | pure | left, right, keys | stable duplicate-key ordering |
| FLEKTOR.S3:GET | connector | idempotent | bucket, key, accessKeyId, secretAccessKey | missing or truncated object |
| FLEKTOR.S3:PUT | connector | at_least_once | bucket, key, accessKeyId, secretAccessKey | same-content retry |
| FLEKTOR.SHELL:RUN | connector | at_least_once | command | cancel entire process group |
| FLEKTOR.SQL:BATCH | connector | by idempotencyMode | connectionProfile, driverProfile | rollback failed batch |
| FLEKTOR.SQL:EXECUTE | connector | by idempotencyMode | connectionProfile, driverProfile | row count and rollback |
| FLEKTOR.SQL:QUERY | connector | idempotent | connectionProfile, driverProfile | nullable fields under streaming |
| FLEKTOR.SSH:RUN | connector | at_least_once | host, username, knownHosts, hostKey, argv | disconnect during execution |
| FLEKTOR.SSH:SFTP | connector | at_least_once | host, username, knownHosts, hostKey, direction, source, destination | interrupted transfer leaves no final file |
| core.assert | kernel + Host | pure | condition | failure includes safe path |
| core.batch | Host | idempotent | items, batchSize, body | partial batch retains individual results |
| core.continue_as_new | Host | idempotent | event, carryState | new run ID and prior history |
| core.delay | Host | idempotent | — | single wake after clock advance and restart |
| core.end | kernel + Host | pure | — | terminal result with no extra effects |
| core.entity_call | Host | idempotent | target | serialize two commands per entity |
| core.for_each | Host | idempotent | body | ordered bounded fanout with one failure |
| core.human_task | Host | idempotent | taskId, title | duplicate or unauthorized decision and expiry |
| core.lock | Host | idempotent | key | reject stale fence |
| core.log | Host | pure | message | redact and bound level-specific output |
| core.mapping | kernel + Host | pure | — | project and validate output schema |
| core.match | kernel + Host | pure | cases | null and default branch |
| core.patch | Host | pure | target, patch | old history selects previous branch |
| core.promise | Host | idempotent | mode | expiry and repeated receipt |
| core.publish_event | Host | at_least_once | destination, type, payload | outbox redelivery deduplicates |
| core.set | kernel + Host | idempotent | — | variable scope collision |
| core.signal | Host | idempotent_by_key | target, signal | ordered duplicate signal |
| core.state | Host | idempotent | scope | revision conflict rolls back |
| core.try | Host | idempotent | body | compensate after intermediate failure |
| core.wait_callback | Host | idempotent | timeoutMs | late and duplicate callbacks |
| core.wait_event | Host | idempotent | eventName, correlationKey, timeoutMs | preexisting event and timeout |
| core.while | Host | idempotent | condition, body, limit | iteration ceiling and cancellation |
| core.workflow_call | Host | idempotent | workflowId | existing child and parent shutdown |
