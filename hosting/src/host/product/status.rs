use std::collections::BTreeMap;

use tokio::time::timeout;

use crate::contracts::telemetry::Metrics;
use crate::core_runtime::internal::RuntimeConfigRegistry;
use crate::domain::context::{InvocationTarget, NodeContext};
use crate::engine_core::host::plugin_status::{HostPluginIdentity, HostPluginPackageStatus};
use crate::engine_core::host::product::FlektorRuntimeReadHandle;
use crate::engine_core::host::status::{
    AdmissionStatus, ConfigStatus, HOST_STATUS_DEADLINE, HOST_STATUS_ENTRY_LIMIT, HostStatus,
    HostStatusError, MembershipStatus, PackageUsageStatus, ReadinessStatus, RegistryStatus,
    StatusObservation, WorkerStatus, WorkflowTagStatus, WorkflowUsageStatus,
};

impl FlektorRuntimeReadHandle {
    pub(crate) async fn host_status(&self) -> Result<HostStatus, HostStatusError> {
        timeout(HOST_STATUS_DEADLINE, self.snapshot_host_status())
            .await
            .map_err(|_| HostStatusError::DeadlineExceeded)?
    }

    async fn snapshot_host_status(&self) -> Result<HostStatus, HostStatusError> {
        let readiness = self.readiness().await;
        let readiness = ReadinessStatus {
            ready: readiness.ready,
            reasons: readiness
                .reasons()
                .into_iter()
                .map(|reason| reason.code().to_owned())
                .collect(),
            listener_connections: readiness.listener_connections,
            observation: StatusObservation::process_local(),
        };
        let config_status = self.runtime_config.status_view().await;
        let config = ConfigStatus {
            revision: config_status.revision,
            fingerprint: config_status.fingerprint,
            loaded_at: config_status.loaded_at,
            desired_revision: config_status.desired_revision,
            pending_restart_paths: config_status.pending_restart_paths,
            dynamic_paths: config_status.dynamic_paths,
            after_drain_paths: config_status.after_drain_paths,
            restart_paths: config_status.restart_paths,
            reloads_applied: config_status.reloads_applied,
            reloads_rejected: config_status.reloads_rejected,
            apply_failed_reloads: config_status.apply_failed_reloads,
            configuration_revision: config_status.configuration_revision,
            last_rejection: config_status.last_rejection,
            observation: StatusObservation::process_local(),
        };
        let (workflow_tags, workflow_tags_truncated, workflow_tags_observation) =
            match &self.workflow_registry {
                Some(registry) => {
                    let (bindings, truncated, observed_at) = registry
                        .cached_tag_bindings_with_observation(HOST_STATUS_ENTRY_LIMIT)
                        .map_err(|_| HostStatusError::RegistryUnavailable)?;
                    (
                        bindings
                            .into_iter()
                            .map(|binding| WorkflowTagStatus {
                                registry_key: binding.registry_key,
                                tag: binding.tag,
                                version: binding.version.to_string(),
                            })
                            .collect(),
                        truncated,
                        StatusObservation::cached(observed_at),
                    )
                }
                None => (Vec::new(), false, StatusObservation::process_local()),
            };
        let usage = self.active_usage().await?;
        let (mut plugin_packages, plugin_packages_truncated) =
            if let Some(provider) = &self.plugin_status_provider {
                let mut snapshot = timeout(
                    HOST_STATUS_DEADLINE,
                    provider.snapshot(HOST_STATUS_ENTRY_LIMIT),
                )
                .await
                .map_err(|_| HostStatusError::DeadlineExceeded)?;
                snapshot.packages.truncate(HOST_STATUS_ENTRY_LIMIT);
                (snapshot.packages, snapshot.truncated)
            } else {
                (Vec::<HostPluginPackageStatus>::new(), false)
            };
        for package in &mut plugin_packages {
            if let Some(identity) = &package.applied_identity {
                (package.pin_count, package.pins_available) = usage.plugin_pin_usage(identity);
            }
        }
        let registry = RegistryStatus {
            catalog_fingerprint: self.catalog_fingerprint.clone(),
            workflow_tags,
            workflow_tags_truncated,
            workflow_usage: usage.workflow,
            package_usage: usage.packages,
            usage_approximate: true,
            usage_truncated: usage.truncated,
            observation: StatusObservation::process_local(),
            workflow_tags_observation,
            usage_observation: StatusObservation::live(),
        };
        let worker = WorkerStatus {
            lifecycle: self.worker_handle.as_ref().map(|handle| handle.lifecycle()),
            in_flight: self
                .worker_handle
                .as_ref()
                .map_or(0, |handle| handle.in_flight()),
            concurrency_effective: self
                .worker
                .as_ref()
                .map(|worker| worker.effective_concurrency()),
            active_workers: 0,
            draining_workers: 0,
            stale_workers: 0,
            observation: StatusObservation::process_local(),
            placement_observation: StatusObservation::process_local(),
        };
        let worker = if let Some(placement) = &self.placement {
            let descriptors = placement
                .workers(&NodeContext::new())
                .await
                .map_err(|_| HostStatusError::WorkersUnavailable)?;
            let mut worker = descriptors
                .into_iter()
                .fold(worker, |mut counts, descriptor| {
                    counts.count_worker(descriptor.state);
                    counts
                });
            worker.placement_observation = StatusObservation::live();
            Metrics::placement_workers_gauge("active", worker.active_workers);
            Metrics::placement_workers_gauge("draining", worker.draining_workers);
            Metrics::placement_workers_gauge("stale", worker.stale_workers);
            worker
        } else {
            Metrics::placement_workers_gauge("active", 0);
            Metrics::placement_workers_gauge("draining", 0);
            Metrics::placement_workers_gauge("stale", 0);
            worker
        };
        let (membership_configured, membership_state, epoch) = match &self.worker {
            Some(worker) => worker.membership_status().await,
            None => (self.membership_configured, None, None),
        };
        let membership = MembershipStatus {
            configured: membership_configured,
            state: membership_state,
            epoch,
            observation: StatusObservation::process_local(),
        };
        let plugin_packages_observation = if self.plugin_status_provider.is_some() {
            StatusObservation::live()
        } else {
            StatusObservation::process_local()
        };
        Ok(HostStatus {
            lifecycle: self.host_lifecycle,
            lifecycle_observation: StatusObservation::process_local(),
            admission: match &self.worker {
                Some(worker) => match worker.has_paused_admission().await {
                    Ok(true) => AdmissionStatus::Paused,
                    Ok(false) => AdmissionStatus::Open,
                    Err(_) => AdmissionStatus::Unknown,
                },
                None => AdmissionStatus::Open,
            },
            admission_observation: StatusObservation::process_local(),
            config,
            registry,
            worker,
            membership,
            readiness,
            packages: self.packages.clone(),
            packages_truncated: self.packages_truncated,
            packages_observation: StatusObservation::process_local(),
            plugin_packages,
            plugin_packages_truncated,
            plugin_packages_observation,
            process_scoped_keys: RuntimeConfigRegistry::process_scoped()
                .map(str::to_owned)
                .collect(),
            process_scoped_keys_observation: StatusObservation::process_local(),
        })
    }

    async fn active_usage(&self) -> Result<ActiveUsageSnapshot, HostStatusError> {
        let statuses = ["running", "pausing", "paused", "compensating"].map(str::to_owned);
        let executions = self
            .list_executions(None, &statuses, HOST_STATUS_ENTRY_LIMIT + 1)
            .await
            .map_err(|_| HostStatusError::UsageUnavailable)?;
        let mut truncated = executions.len() > HOST_STATUS_ENTRY_LIMIT;
        let mut workflow_counts = BTreeMap::<(String, String), u64>::new();
        let mut package_counts = BTreeMap::<(String, String), u64>::new();
        for execution in executions.into_iter().take(HOST_STATUS_ENTRY_LIMIT) {
            if let Some((workflow_id, version)) = match &execution.target {
                InvocationTarget::WorkflowRun {
                    workflow_id,
                    version,
                    ..
                }
                | InvocationTarget::WorkflowHandler {
                    workflow_id,
                    version,
                    ..
                }
                | InvocationTarget::WorkflowInstance {
                    workflow_id,
                    version,
                    ..
                } => Some((workflow_id.clone(), version.to_string())),
                _ => None,
            } {
                *workflow_counts.entry((workflow_id, version)).or_default() += 1;
            }
            for (index, pin) in execution
                .pins
                .packages
                .values()
                .take(HOST_STATUS_ENTRY_LIMIT + 1)
                .enumerate()
            {
                if index == HOST_STATUS_ENTRY_LIMIT {
                    truncated = true;
                    break;
                }
                let key = (pin.package_id.clone(), pin.version.clone());
                if let Some(count) = package_counts.get_mut(&key) {
                    *count += 1;
                } else if package_counts.len() < HOST_STATUS_ENTRY_LIMIT {
                    package_counts.insert(key, 1);
                } else {
                    truncated = true;
                }
            }
        }
        Ok(ActiveUsageSnapshot::from_counts(
            workflow_counts,
            package_counts,
            truncated,
        ))
    }
}

struct ActiveUsageSnapshot {
    workflow: Vec<WorkflowUsageStatus>,
    packages: Vec<PackageUsageStatus>,
    truncated: bool,
}

impl ActiveUsageSnapshot {
    fn from_counts(
        workflow_counts: BTreeMap<(String, String), u64>,
        package_counts: BTreeMap<(String, String), u64>,
        mut truncated: bool,
    ) -> Self {
        let workflow_count = workflow_counts.len();
        let package_count = package_counts.len();
        let workflow = workflow_counts
            .into_iter()
            .take(HOST_STATUS_ENTRY_LIMIT)
            .map(
                |((workflow_id, version), active_executions)| WorkflowUsageStatus {
                    workflow_id,
                    version,
                    active_executions,
                },
            )
            .collect::<Vec<_>>();
        let package_limit = HOST_STATUS_ENTRY_LIMIT.saturating_sub(workflow.len());
        let packages = package_counts
            .into_iter()
            .take(package_limit)
            .map(
                |((package_id, version), active_executions)| PackageUsageStatus {
                    package_id,
                    version,
                    active_executions,
                },
            )
            .collect::<Vec<_>>();
        truncated |= workflow_count > workflow.len() || package_count > packages.len();
        Self {
            workflow,
            packages,
            truncated,
        }
    }

    fn plugin_pin_usage(&self, identity: &HostPluginIdentity) -> (u64, bool) {
        let count = self
            .packages
            .iter()
            .find(|usage| {
                usage.package_id == identity.package_id && usage.version == identity.version
            })
            .map_or(0, |usage| usage.active_executions);
        (count, !self.truncated)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::ActiveUsageSnapshot;
    use crate::domain::context::WorkerState;
    use crate::engine_core::host::plugin_status::{
        HostPluginIdentity, HostPluginPackageStatus, HostPluginState, HostPluginStatusProvider,
        HostPluginStatusSnapshot,
    };
    use crate::engine_core::host::product::FlektorRuntime;
    use crate::engine_core::host::status::{
        HOST_STATUS_ENTRY_LIMIT, StatusObservation, WorkerStatus,
    };
    use std::collections::BTreeMap;

    struct FixedPluginStatusProvider {
        packages: Vec<HostPluginPackageStatus>,
    }

    #[async_trait::async_trait]
    impl HostPluginStatusProvider for FixedPluginStatusProvider {
        async fn snapshot(&self, limit: usize) -> HostPluginStatusSnapshot {
            HostPluginStatusSnapshot {
                packages: self.packages.iter().take(limit).cloned().collect(),
                truncated: self.packages.len() > limit,
            }
        }
    }

    #[test]
    fn usage_counts_are_bounded_by_the_combined_entry_limit() {
        // Arrange
        let workflow_counts = (0..HOST_STATUS_ENTRY_LIMIT)
            .map(|index| ((format!("workflow-{index}"), "1.0.0".to_owned()), 1));
        let package_counts = (0..HOST_STATUS_ENTRY_LIMIT)
            .map(|index| ((format!("package-{index}"), "1.0.0".to_owned()), 1));

        // Act
        let snapshot = ActiveUsageSnapshot::from_counts(
            BTreeMap::from_iter(workflow_counts),
            BTreeMap::from_iter(package_counts),
            false,
        );

        // Assert
        assert_eq!(
            snapshot.workflow.len() + snapshot.packages.len(),
            HOST_STATUS_ENTRY_LIMIT
        );
        assert!(snapshot.packages.is_empty());
        assert!(snapshot.truncated);
    }

    #[test]
    fn plugin_pin_usage_matches_the_applied_package_identity() {
        // Arrange
        let usage = ActiveUsageSnapshot::from_counts(
            BTreeMap::new(),
            BTreeMap::from([(("flektor.connector.http".into(), "1.2.3".into()), 4)]),
            false,
        );
        let identity = HostPluginIdentity {
            package_id: "flektor.connector.http".into(),
            version: "1.2.3".into(),
            ..HostPluginIdentity::default()
        };

        // Act
        let pin_usage = usage.plugin_pin_usage(&identity);

        // Assert
        assert_eq!(pin_usage, (4, true));
    }

    #[test]
    fn host_status_counts_workers_by_state_without_worker_identity() {
        // Arrange
        let mut status = WorkerStatus {
            lifecycle: None,
            in_flight: 0,
            concurrency_effective: None,
            active_workers: 0,
            draining_workers: 0,
            stale_workers: 0,
            observation: StatusObservation::process_local(),
            placement_observation: StatusObservation::process_local(),
        };

        // Act
        for state in [
            WorkerState::Active,
            WorkerState::Active,
            WorkerState::Draining,
            WorkerState::Stale,
            WorkerState::Unavailable,
        ] {
            status.count_worker(state);
        }

        // Assert
        assert_eq!(status.active_workers, 2);
        assert_eq!(status.draining_workers, 1);
        assert_eq!(status.stale_workers, 2);
    }

    #[tokio::test]
    async fn host_status_includes_verified_plugin_identity_and_active_pin_count() {
        // Arrange
        let identity = HostPluginIdentity {
            package_id: "flektor.connector.http".into(),
            version: "1.2.3".into(),
            target_triple: "aarch64-apple-darwin".into(),
            artifact_sha256: "sha256:artifact".into(),
        };
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        runtime.plugin_status_provider = Some(Arc::new(FixedPluginStatusProvider {
            packages: vec![HostPluginPackageStatus {
                desired_identity: Some(identity.clone()),
                applied_identity: Some(identity.clone()),
                state: HostPluginState::Active,
                installed: true,
                verified: true,
                active: true,
                ..HostPluginPackageStatus::default()
            }],
        }));

        // Act
        let status = runtime
            .read_handle()
            .host_status()
            .await
            .expect("host status");

        // Assert
        let plugin = status.plugin_packages.first().expect("plugin status");
        assert_eq!(plugin.desired_identity.as_ref(), Some(&identity));
        assert_eq!(plugin.applied_identity.as_ref(), Some(&identity));
        assert_eq!(plugin.state, HostPluginState::Active);
        assert!(plugin.installed);
        assert!(plugin.verified);
        assert!(plugin.active);
        assert!(!plugin.failed);
        assert_eq!(plugin.pin_count, 0);
        assert!(plugin.pins_available);
        assert!(!status.plugin_packages_truncated);
    }

    #[tokio::test]
    async fn host_status_bounds_plugin_package_snapshots() {
        // Arrange
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        runtime.plugin_status_provider = Some(Arc::new(FixedPluginStatusProvider {
            packages: (0..=HOST_STATUS_ENTRY_LIMIT)
                .map(|index| HostPluginPackageStatus {
                    desired_identity: Some(HostPluginIdentity {
                        package_id: format!("plugin-{index}"),
                        ..HostPluginIdentity::default()
                    }),
                    ..HostPluginPackageStatus::default()
                })
                .collect(),
        }));

        // Act
        let status = runtime
            .read_handle()
            .host_status()
            .await
            .expect("host status");

        // Assert
        assert_eq!(status.plugin_packages.len(), HOST_STATUS_ENTRY_LIMIT);
        assert!(status.plugin_packages_truncated);
    }
}
