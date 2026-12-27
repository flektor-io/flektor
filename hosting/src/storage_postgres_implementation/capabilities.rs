//! Reviewed capability declarations for the PostgreSQL port implementations.

/// Capabilities and explicit exclusions for one PostgreSQL-backed port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostgresPortCapabilities {
    /// Stable port or adapter family name.
    pub port: &'static str,
    /// Guarantees implemented by the current PostgreSQL adapter.
    pub supported: &'static [&'static str],
    /// Operations intentionally not implemented by this adapter.
    pub unsupported: &'static [&'static str],
}

/// Capability inventory for the PostgreSQL adapters.
///
/// `ExecutionStore::capabilities` remains the machine-readable source for the
/// execution authority guarantees. This catalog records the finer-grained
/// guarantees of the other ports and the explicit exclusions of this provider.
pub const POSTGRES_PORT_CAPABILITIES: &[PostgresPortCapabilities] = &[
    PostgresPortCapabilities {
        port: "ExecutionStore",
        supported: &[
            "atomic_commit",
            "idempotent_commit",
            "replay",
            "leases",
            "outbox",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "StateStorePort",
        supported: &[
            "scope_isolation",
            "compare_and_set",
            "atomic_batch",
            "monotonic_revision",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "LockPort",
        supported: &[
            "monotonic_fencing",
            "bounded_wait",
            "cancellation",
            "release_owner",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "TimerPort",
        supported: &["durable_deadline", "replay_identity", "cancellation"],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "SchedulerAdapter",
        supported: &[
            "durable_schedule",
            "occurrence_claim_fencing",
            "duplicate_claim_exclusion",
        ],
        unsupported: &["queue_dispatch"],
    },
    PostgresPortCapabilities {
        port: "SourceBindingRegistryPort",
        supported: &["revisioned_binding", "scope_isolation"],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "EventIngressPort",
        supported: &["durable_receipt", "digest_conflict", "wake_reconciliation"],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "EventPort",
        supported: &["durable_wait", "event_replay", "scoped_delivery"],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "VQueuePort",
        supported: &[
            "durable_delivery",
            "queue_pause",
            "delivery_leases",
            "idempotent_enqueue",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "EngineMembershipPort",
        supported: &[
            "monotonic_epoch",
            "heartbeat_lease",
            "stale_recovery",
            "commit_fencing",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "PlacementPort",
        supported: &[
            "durable_descriptors",
            "selector_filter",
            "membership_filter",
        ],
        unsupported: &["claim_confirmation"],
    },
    PostgresPortCapabilities {
        port: "HumanTaskPort",
        supported: &[
            "scoped_persistence",
            "idempotent_decisions",
            "assignee_and_deadline",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "EntityStorePort",
        supported: &["scoped_state", "fenced_entity_lock", "atomic_state_commit"],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "EntityInboxPort",
        supported: &["idempotent_receipts", "scope_isolation"],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "EntityCommandOutboxPort",
        supported: &[
            "at_least_once_delivery",
            "lease_fencing",
            "idempotent_acknowledgement",
        ],
        unsupported: &[],
    },
    PostgresPortCapabilities {
        port: "BlobReferenceRegistry",
        supported: &[
            "pending_reference_registration",
            "recoverable_upload_obligation",
            "provider_confirmation",
        ],
        unsupported: &["object_bytes_upload"],
    },
    PostgresPortCapabilities {
        port: "DurablePromisePort",
        supported: &[
            "scoped_persistence",
            "digest_only_bearer_storage",
            "encrypted_awakeable_escrow",
            "idempotent_settlement",
            "transactional_wake_obligations",
            "bounded_expiry_sweep",
        ],
        unsupported: &["wake_delivery_relay", "host_composition"],
    },
];

/// Returns the capability declaration for a port implemented by this provider.
#[must_use]
pub fn postgres_port_capabilities(port: &str) -> Option<&'static PostgresPortCapabilities> {
    POSTGRES_PORT_CAPABILITIES
        .iter()
        .find(|capabilities| capabilities.port == port)
}

#[cfg(test)]
mod tests {
    use super::{POSTGRES_PORT_CAPABILITIES, postgres_port_capabilities};
    use std::collections::BTreeSet;

    #[test]
    fn every_postgres_port_has_unique_reviewed_capabilities() {
        // Arrange
        let expected = BTreeSet::from([
            "ExecutionStore",
            "StateStorePort",
            "LockPort",
            "TimerPort",
            "SchedulerAdapter",
            "SourceBindingRegistryPort",
            "EventIngressPort",
            "EventPort",
            "VQueuePort",
            "EngineMembershipPort",
            "PlacementPort",
            "HumanTaskPort",
            "EntityStorePort",
            "EntityInboxPort",
            "EntityCommandOutboxPort",
            "BlobReferenceRegistry",
            "DurablePromisePort",
        ]);

        // Act
        let actual = POSTGRES_PORT_CAPABILITIES
            .iter()
            .map(|capabilities| capabilities.port)
            .collect::<BTreeSet<_>>();

        // Assert
        assert_eq!(actual, expected);
        for capabilities in POSTGRES_PORT_CAPABILITIES {
            assert!(!capabilities.supported.is_empty());
            assert_eq!(
                capabilities.supported.len(),
                capabilities.supported.iter().collect::<BTreeSet<_>>().len()
            );
            assert!(
                capabilities
                    .unsupported
                    .iter()
                    .all(|item| !capabilities.supported.contains(item))
            );
            assert_eq!(
                postgres_port_capabilities(capabilities.port),
                Some(capabilities)
            );
        }
    }
}
