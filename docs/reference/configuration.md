# Configuration reference

This page is generated from the versioned Runtime Configuration and HostOptions JSON Schemas. Update the owning Rust registry or schema source, regenerate the schemas, then run `./scripts/sync_generated.sh --write --only references`.

## Runtime configuration snapshot

Schema version: `https://flektor.io/contracts/1.0.0/schemas/runtime-config.schema.json`.

| Field | Type | Constraints |
| --- | --- | --- |
| `fingerprint` | string | — |
| `loadedAt` | string | format: date-time |
| `revision` | string | min length: 1 |
| `schemaVersion` | integer | — |
| `values` | object | — |

Runtime values are grouped under `values`; the rows below show their dotted configuration keys.

| Key | Type | Presence | Constraints | Description |
| --- | --- | --- | --- | --- |
| `values.allowNodeTerminate` | boolean | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.audit` | object | optional | — | — |
| `values.audit.begin` | boolean | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.audit.maxAttempts` | integer | optional | min: 1; max: 10; mutability: startupOnly; level: startup; invariants: — | — |
| `values.audit.maxInFlight` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.audit.timeoutMs` | integer | optional | min: 10; max: 60000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.blobOffload` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.casRetryPolicy` | object | optional | — | — |
| `values.casRetryPolicy.baseDelayMs` | integer | optional | min: 1; max: 60000; mutability: dynamic; level: reloadable; invariants: casRetry.baseDelayMs <= casRetry.maxDelayMs | — |
| `values.casRetryPolicy.maxAttempts` | integer | optional | min: 1; max: 64; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.casRetryPolicy.maxDelayMs` | integer | optional | min: 1; max: 60000; mutability: dynamic; level: reloadable; invariants: casRetry.baseDelayMs <= casRetry.maxDelayMs | — |
| `values.connectors` | object | optional | — | — |
| `values.connectors.flektor-cache` | object | optional | — | — |
| `values.connectors.flektor-cache.maxBytes` | integer | optional | min: 1024; max: 536870912; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-cache.maxConnections` | integer | optional | min: 1; max: 1000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-cache.maxRows` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-cache.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-data-plane` | object | optional | — | — |
| `values.connectors.flektor-data-plane.maxBytes` | integer | optional | min: 1024; max: 536870912; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-data-plane.maxConnections` | integer | optional | min: 1; max: 1000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-data-plane.maxRows` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-data-plane.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-dataframe` | object | optional | — | — |
| `values.connectors.flektor-dataframe.maxBytes` | integer | optional | min: 1024; max: 536870912; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-dataframe.maxConnections` | integer | optional | min: 1; max: 1000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-dataframe.maxRows` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-dataframe.maxThreads` | integer | optional | min: 1; max: 256; mutability: startupOnly; level: startup; invariants: — | — |
| `values.connectors.flektor-dataframe.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-docker` | object | optional | — | — |
| `values.connectors.flektor-docker.maxOutputBytes` | integer | optional | min: 1024; max: 67108864; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-docker.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-http` | object | optional | — | — |
| `values.connectors.flektor-http.maxBytes` | integer | optional | min: 1024; max: 536870912; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-http.maxTimeoutMs` | integer | optional | min: 1; max: 120000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-kubernetes` | object | optional | — | — |
| `values.connectors.flektor-kubernetes.maxLogBytes` | integer | optional | min: 1024; max: 8388608; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-kubernetes.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-s3` | object | optional | — | — |
| `values.connectors.flektor-s3.maxBytes` | integer | optional | min: 1024; max: 536870912; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-s3.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-shell` | object | optional | — | — |
| `values.connectors.flektor-shell.maxOutputBytes` | integer | optional | min: 1024; max: 67108864; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-shell.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-sql` | object | optional | — | — |
| `values.connectors.flektor-sql.maxBytes` | integer | optional | min: 1024; max: 536870912; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-sql.maxConnections` | integer | optional | min: 1; max: 1000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-sql.maxRows` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-sql.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.connectors.flektor-ssh` | object | optional | — | — |
| `values.connectors.flektor-ssh.maxTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.decisionBudget` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.decisionTrace` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.dependencies` | object | optional | mutability: dynamic; level: reloadable; invariants: — | — |
| `values.executions` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.executions.maxInFlight` | integer | optional | min: 1; max: 1000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.limits` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.limits.maxTimerMs` | integer | optional | min: 1; max: 31536000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.limits.retainedPayloadBytes` | integer | optional | min: 1; max: 9007199254740991; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability` | object | optional | — | — |
| `values.observability.maxWorkflowLabels` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.metrics` | object | optional | — | — |
| `values.observability.metrics.bucketProfiles` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.metrics.intervalMs` | integer | optional | min: 1; max: 86400000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.metrics.maxSeries` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.metrics.views` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.metrics.workflow` | object | optional | — | — |
| `values.observability.metrics.workflow.customPrefix` | string | optional | min length: 1; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.metrics.workflow.enabled` | boolean | optional | mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.maxBucketBoundaries` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.maxDimensionsPerMetric` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.maxMetricsPerWorkflow` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.maxNodeLabelsPerWorkflow` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.maxSeriesPerWorkflow` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.maxValuesPerDimension` | integer | optional | min: 1; max: 1000000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.onExceed` | string | optional | min length: 1; values: reject, disable; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.metrics.workflow.openValues` | string | optional | min length: 1; values: allowed, denied; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.observability.minimumLogLevel` | string / null | optional | min length: 1; values: TRACE, DEBUG, INFO, WARN, ERROR, None; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.sinkTimeoutMs` | integer | optional | min: 10; max: 60000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.observability.summaryEventsEnabled` | boolean | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.placement` | object | optional | — | — |
| `values.placement.enforcement` | string | optional | min length: 1; values: off, enforce; mutability: startupOnly; level: startup; invariants: — | — |
| `values.placement.maxWorkerSlots` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.placement.staleAfterMs` | integer | optional | min: 1; max: 86400000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.promises` | object | optional | — | — |
| `values.promises.maxCallbackDeadlineMs` | integer | optional | min: 1; max: 300000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.promises.maxCallbackPayloadBytes` | integer | optional | min: 1; max: 16777216; mutability: startupOnly; level: startup; invariants: — | — |
| `values.promises.maxCallbackRequestsPerMinute` | integer | optional | min: 1; max: 100000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.promises.maxPendingPerExecution` | integer | optional | min: 1; max: 1000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.promises.maxPendingPerScope` | integer | optional | min: 1; max: 100000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.promises.maxTtlMs` | integer | optional | min: 1; max: 31536000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.queue` | object | optional | — | — |
| `values.queue.capacity` | integer | optional | min: 1025; max: 4194305; mutability: startupOnly; level: startup; invariants: — | — |
| `values.recovery` | object | optional | — | — |
| `values.recovery.consecutiveFailureThreshold` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.recovery.maxBatchExecutions` | integer | optional | min: 1; max: 1000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.recovery.maxInFlight` | integer | optional | min: 1; max: 1024; mutability: startupOnly; level: startup; invariants: — | — |
| `values.recovery.maxPreviewsPerScope` | integer | optional | min: 1; max: 100; mutability: startupOnly; level: startup; invariants: — | — |
| `values.recovery.previewTtlSeconds` | integer | optional | min: 1; max: 3600; mutability: startupOnly; level: startup; invariants: — | — |
| `values.recovery.ratePerSecond` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.redactionPlanCapacity` | integer | optional | min: 1; max: 4096; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.retention` | object | optional | — | — |
| `values.retention.archive` | object | optional | — | — |
| `values.retention.archive.archiveAfterS` | integer | optional | min: 0; max: 31536000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.archive.chunkBytes` | integer | optional | min: 1; max: 67108864; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.archive.enabled` | boolean | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.archive.exportsPerScopePerMinute` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.archive.maxBytes` | integer | optional | min: 1; max: 1073741824; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.archive.maxConcurrent` | integer | optional | min: 1; max: 256; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.archive.maxConcurrentPerScope` | integer | optional | min: 1; max: 64; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.connectorIdempotencyS` | integer | optional | min: 3600; max: 7776000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.idempotency` | object / null | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.journal` | object / null | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.metadata` | object / null | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.publicationTerminalS` | integer | optional | min: 3600; max: 2592000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.result` | object / null | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.sharedState` | object / null | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.sharedStatePermanent` | boolean | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.retention.snapshots` | object / null | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.schedules` | object | optional | — | — |
| `values.schedules.maxBackfillOccurrences` | integer | optional | min: 1; max: 100; mutability: startupOnly; level: startup; invariants: — | — |
| `values.schedules.maxBackfillRangeMs` | integer | optional | min: 1; max: 2678400000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.schedules.maxConcurrentBackfillsPerScope` | integer | optional | min: 1; max: 32; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server` | object | optional | — | — |
| `values.server.bodyReadTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.concurrencyPerConnection` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.headerReadTimeoutMs` | integer | optional | min: 1; max: 300000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.http2KeepaliveS` | integer | optional | min: 1; max: 3600; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.http2KeepaliveTimeoutS` | integer | optional | min: 1; max: 3600; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.http2MaxConcurrentStreams` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxAdminConnections` | integer | optional | min: 1; max: 65536; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxBatchRequests` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxConcurrentStreams` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxControlConnections` | integer | optional | min: 1; max: 65536; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxControlPageSize` | integer | optional | min: 1; max: 1024; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxEngineConnections` | integer | optional | min: 1; max: 65536; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxInflightMessagesPerScope` | integer | optional | min: 1; max: 65536; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxInflightMessagesPerWorkflow` | integer | optional | min: 1; max: 4096; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxRequestBytes` | integer | optional | min: 65536; max: 67108864; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxStreamChunkBytes` | integer | optional | min: 1024; max: 1048576; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.maxWorkerConnections` | integer | optional | min: 1; max: 65536; mutability: startupOnly; level: startup; invariants: — | — |
| `values.server.tcpKeepaliveS` | integer | optional | min: 1; max: 3600; mutability: startupOnly; level: startup; invariants: — | — |
| `values.sessions` | object | optional | — | — |
| `values.sessions.maxControlReceipts` | integer | optional | min: 16; max: 1000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.sessions.maxNodeTestSessions` | integer | optional | min: 16; max: 1000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.sessions.maxResultSessions` | integer | optional | min: 16; max: 1000000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.sessions.terminalMonitor` | object | optional | — | — |
| `values.sessions.terminalMonitor.maxFailures` | integer | optional | min: 1; max: 100; mutability: startupOnly; level: startup; invariants: — | — |
| `values.sessions.terminalMonitor.retryInitialMs` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: sessions.terminalMonitor.retryInitialMs <= sessions.terminalMonitor.retryMaxMs | — |
| `values.sessions.terminalMonitor.retryMaxMs` | integer | optional | min: 1; max: 60000; mutability: startupOnly; level: startup; invariants: sessions.terminalMonitor.retryInitialMs <= sessions.terminalMonitor.retryMaxMs | — |
| `values.sessions.watchPollIntervalMs` | integer | optional | min: 10; max: 5000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.telemetry` | object | optional | — | — |
| `values.telemetry.spans` | object | optional | — | — |
| `values.telemetry.spans.enabled` | boolean | optional | mutability: dynamic; level: reloadable; invariants: — | — |
| `values.telemetry.spans.sampleRateBasisPoints` | integer | optional | min: 0; max: 10000; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.validatedDocumentCapacity` | integer | optional | min: 1; max: 4096; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.visibility` | object | optional | — | — |
| `values.visibility.enabled` | boolean | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.lagThresholdMs` | integer | optional | min: 1; max: 3600000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.maxAttributeBytes` | integer | optional | min: 1; max: 256; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.maxAttributes` | integer | optional | min: 1; max: 16; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.maxCardinality` | integer | optional | min: 1; max: 1000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.queryMaxPageSize` | integer | optional | min: 1; max: 200; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.queryMaxTerms` | integer | optional | min: 1; max: 32; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.queryRatePerMinute` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.visibility.rebuildRatePerSecond` | integer | optional | min: 1; max: 10000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker` | object | optional | — | — |
| `values.worker.capabilities` | array | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.capacityClass` | string | optional | min length: 1; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.claimLeaseMs` | integer | optional | min: 1000; max: 3600000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.concurrency` | integer | optional | min: 1; max: 4096; mutability: dynamic; level: reloadable; invariants: — | — |
| `values.worker.deliveryRetryDelayMs` | integer | optional | min: 1; max: 60000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.eventDispatchLimit` | integer | optional | min: 1; max: 1024; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.idleReceiveWaitMs` | integer | optional | min: 1; max: 1000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.labels` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.maxInFlightActivations` | integer | optional | min: 1; max: 16384; mutability: dynamic; level: reloadable; invariants: worker.maxInFlightActivations >= worker.concurrency | — |
| `values.worker.maxJobWaitMs` | integer | optional | min: 1; max: 60000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.outboxSweepIntervalMs` | integer | optional | min: 10; max: 60000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.ownerId` | string | optional | min length: 1; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.protocolRange` | object | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.receiveBatchSize` | integer | optional | min: 1; max: 256; mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.scopes` | array | optional | mutability: startupOnly; level: startup; invariants: — | — |
| `values.worker.shutdownGraceMs` | integer | optional | min: 1; max: 300000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.workflowCallPollIntervalMs` | integer | optional | min: 1; max: 60000; mutability: startupOnly; level: startup; invariants: — | — |
| `values.workflowCompilerCapacity` | integer | optional | min: 1; max: 4096; mutability: dynamic; level: reloadable; invariants: — | — |

## HostOptions

Schema version: `1`. This schema is the flat public JSON shape consumed by the Rust SDK and Host.

| Option | Type | Presence | Constraints | Description |
| --- | --- | --- | --- | --- |
| `allowPrivateNetworks` | boolean | optional | — | — |
| `closeTimeoutMs` | union | optional | — | Milliseconds the Host and the SDK wait while closing; 30000 when omitted. The maximum equals loopback.maxStopDeadlineMs in limits.json. |
| `egressOrigins` | array | optional | — | — |
| `errorResponseMaxBytes` | union | optional | — | Maximum decoded bytes retained from a non-successful unary response; 65536 when omitted. |
| `hostConfig` | union | optional | — | — |
| `nodeCachePolicy` | string | optional | default: on; values: on, off | Enables node-result cache policies; set to off to preserve pre-activation behavior during the compatibility window. |
| `portBridgeEndpoint` | union | optional | — | — |
| `portBridgeProtocol` | enum | optional | values: connect, json, None | — |
| `portBridgeToken` | union | optional | — | — |
| `responseMaxBytes` | union | optional | — | Maximum decoded bytes accepted in a successful unary response; 8388608 when omitted. |
| `resultReservationMs` | union | optional | — | Milliseconds a terminal-result reservation waits for its execution to start; 5000 when omitted. |
| `startupTimeoutMs` | integer | optional | min: 1; max: 300000 | Maximum time the managed Host waits for startup; defaults to 30000 ms. |
| `token` | union | optional | — | — |

Sources: [`contracts/1.0.0/schemas/runtime-config.schema.json`](../../contracts/1.0.0/schemas/runtime-config.schema.json), [`contracts/1.0.0/schemas/host-options.schema.json`](../../contracts/1.0.0/schemas/host-options.schema.json).
