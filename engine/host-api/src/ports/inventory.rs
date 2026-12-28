#[expect(
    dead_code,
    reason = "Field or branch is retained for compatibility and diagnostics."
)]
pub(crate) const PORTS: &[(&str, &str)] = &[
    ("Clock", "remotable_with_budget"),
    ("IdGenerator", "non_remotable"),
    ("ExecutionStore", "remotable_with_budget"),
    ("JobQueue", "remotable_with_budget"),
    ("StateStorePort", "remotable_with_budget"),
    ("LockPort", "remotable_with_budget"),
    ("RuntimeProfilePort", "remotable_with_budget"),
    ("PlacementPort", "remotable_with_budget"),
    ("AuthorizationPort", "remotable_with_budget"),
    ("DefinitionTrustRootPort", "remotable_with_budget"),
    ("JobConsumer", "remotable"),
    ("ExecutionCommandPort", "remotable"),
    ("InvocationPort", "remotable"),
    ("WorkflowCallPort", "remotable"),
    ("TimerPort", "remotable"),
    ("SchedulerAdapter", "remotable"),
    ("EventPort", "remotable"),
    ("DurablePromisePort", "remotable"),
    ("HumanTaskPort", "remotable"),
    ("SecretProvider", "remotable"),
    ("SecretStorePort", "remotable"),
    ("BlobStorePort", "remotable"),
    ("ArtifactStorePort", "remotable"),
    ("CacheProvider", "remotable"),
    ("CacheControlPort", "remotable"),
    ("CircuitBreakerStore", "remotable"),
    ("WorkflowCircuitBreakerStore", "remotable"),
    ("ConfigProvider", "remotable"),
    ("SchemaResolverPort", "remotable"),
    ("AssetResolverPort", "remotable"),
    ("EntityStorePort", "remotable"),
    ("EntityInboxPort", "remotable"),
    ("EntityInvocationPort", "remotable"),
    ("EntityDefinitionRegistryPort", "remotable"),
    ("EntityHandlerPort", "remotable"),
    ("EntityCommandOutboxPort", "remotable"),
    ("RuntimeEventSink", "remotable"),
    ("DecisionTracePort", "remotable"),
];

#[expect(
    dead_code,
    reason = "Field or branch is retained for compatibility and diagnostics."
)]
pub(crate) const UNWIRED_TRAITS: &[&str] = &[
    "VQueuePort",
    "LimitPort",
    "SnapshotRepositoryPort",
    "QueueObservationPort",
    "EgressResolver",
    "EgressAuthorizer",
    "RequestIdentitySigner",
];
