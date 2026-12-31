use crate::contracts::ports::{
    DEFAULT_ENGINE_LEASE_MS, DeploymentMutationIdentity, EngineActivation, EngineDrainRequest,
    EngineHeartbeat, EngineLease, EngineMembershipError, EngineMembershipPort,
    EngineMembershipQuery, EngineMembershipState, EngineRegistration, EngineTermination,
    FLOW_CONTROL_BACKEND_MISMATCH, MAX_ENGINE_LIST_LIMIT,
};
use crate::engine::wiring::Engine;
use crate::engine::{CoreError, Duration, NodeContext};
use crate::telemetry::Metrics;
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration as StdDuration, Instant};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::MissedTickBehavior as TimeMissedTickBehavior;
use tokio::time::interval as TimeInterval;
use tokio::time::timeout as TimeTimeout;
use tokio_util::sync::CancellationToken;

pub(crate) const DEFAULT_MEMBERSHIP_SAFETY_MARGIN_PERCENT: u8 = 20;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EngineClusterMembershipStatus {
    pub available: bool,
    pub active_hosts: u32,
    pub starting_hosts: u32,
    pub draining_hosts: u32,
    pub terminated_hosts: u32,
    pub stale_hosts: u32,
    pub self_owner_fingerprint: Option<String>,
    pub self_state: Option<String>,
    pub self_epoch: Option<u64>,
    pub hosts_truncated: bool,
    pub stale_claims_recent: Option<u32>,
}

impl EngineClusterMembershipStatus {
    fn instance_fingerprint(instance_id: &str) -> String {
        let mut digest = Sha256::new();
        digest.update(b"flektor.cluster-status.instance.v1\0");
        digest.update(instance_id.as_bytes());
        format!("sha256:{}", hex::encode(digest.finalize()))
    }

    fn count_membership_states(&mut self, states: impl IntoIterator<Item = EngineMembershipState>) {
        for state in states {
            let count = match state {
                EngineMembershipState::Starting => &mut self.starting_hosts,
                EngineMembershipState::Active => &mut self.active_hosts,
                EngineMembershipState::Draining => &mut self.draining_hosts,
                EngineMembershipState::Terminated => &mut self.terminated_hosts,
                EngineMembershipState::Stale => &mut self.stale_hosts,
            };
            *count = count.saturating_add(1);
        }
    }
}

#[derive(Clone)]
pub(super) struct MembershipLeaseGuard {
    lease: EngineLease,
    valid_until: Instant,
}

impl MembershipLeaseGuard {
    pub(super) fn from_authority(
        lease: EngineLease,
        request_started: Instant,
        safety_margin_percent: u8,
    ) -> Option<Self> {
        let authority_lease = lease
            .expires_at
            .signed_duration_since(lease.authority_now)
            .to_std()
            .ok()?;
        let safety_margin_millis = authority_lease
            .as_millis()
            .checked_mul(u128::from(safety_margin_percent))?
            / 100;
        let safety_margin = StdDuration::from_millis(u64::try_from(safety_margin_millis).ok()?);
        let usable_lease = authority_lease.checked_sub(safety_margin)?;
        let valid_until = request_started.checked_add(usable_lease)?;
        Some(Self { lease, valid_until })
    }

    fn is_current(&self, expected_epoch: u64, now: Instant) -> bool {
        self.lease.state == EngineMembershipState::Active
            && self.lease.epoch == expected_epoch
            && self.valid_until > now
    }

    fn is_valid(&self, now: Instant) -> bool {
        matches!(
            self.lease.state,
            EngineMembershipState::Active | EngineMembershipState::Draining
        ) && self.valid_until > now
    }

    fn permits_commit(&self, expected_epoch: u64, now: Instant) -> bool {
        matches!(
            self.lease.state,
            EngineMembershipState::Active | EngineMembershipState::Draining
        ) && self.lease.epoch == expected_epoch
            && self.valid_until > now
    }
}

/// The lease that every claim and commit checks and the heartbeat refreshes once per second.
///
/// Checks take nanoseconds and run at least twice per node, so they share a read lock. A fair async
/// mutex here queues every execution of the process behind one waiter wake-up at a time. Access is
/// limited to closures so that no caller can hold the lock across an await.
#[derive(Default)]
pub(super) struct MembershipLease(RwLock<Option<MembershipLeaseGuard>>);

impl MembershipLease {
    pub(super) fn inspect<T>(&self, read: impl FnOnce(Option<&MembershipLeaseGuard>) -> T) -> T {
        read(
            self.0
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref(),
        )
    }

    pub(super) fn replace(&self, guard: Option<MembershipLeaseGuard>) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = guard;
    }
}

/// How long the heartbeat waits for the authority. A connection to a database that left the network can
/// stay silent for many minutes, and a lease renewed later than its own length is of no use.
const AUTHORITY_ANSWER_LIMIT: Duration = Duration::from_millis(DEFAULT_ENGINE_LEASE_MS);

/// Membership authority and fencing state owned together by the Engine. The heartbeat task holds a
/// clone, which shares every counter, lock, and flag.
#[derive(Clone)]
pub(super) struct EngineMembership {
    pub(super) instance_id: Option<String>,
    pub(super) registration: Option<EngineRegistration>,
    pub(super) port: Option<Arc<dyn EngineMembershipPort>>,
    pub(super) safety_margin_percent: u8,
    pub(super) epoch: Arc<AtomicU64>,
    pub(super) ready: Arc<AtomicBool>,
    pub(super) authority_unavailable: Arc<AtomicBool>,
    pub(super) lease: Arc<MembershipLease>,
    pub(super) drain_started: Arc<AsyncMutex<Option<Instant>>>,
    pub(super) start: Arc<AsyncMutex<()>>,
    /// Held while the lease changes at the authority. Each change bumps the revision that a drain
    /// or a termination must name, so one that overlapped a heartbeat would be rejected.
    pub(super) lease_change: Arc<AsyncMutex<()>>,
    pub(super) heartbeat_started: Arc<AtomicBool>,
    pub(super) stop: CancellationToken,
}

fn membership_error(error: EngineMembershipError) -> CoreError {
    // This conflict carries no data and tells the operator what to do.
    if matches!(&error, EngineMembershipError::Conflict(reason) if reason == FLOW_CONTROL_BACKEND_MISMATCH)
    {
        return CoreError::Store {
            reason: format!("engine membership: {FLOW_CONTROL_BACKEND_MISMATCH}"),
        };
    }
    CoreError::Store {
        reason: format!("engine membership: {error}", error = "<redacted>"),
    }
}

impl EngineMembership {
    fn map_error(&self, error: EngineMembershipError) -> CoreError {
        self.authority_unavailable.store(
            matches!(&error, EngineMembershipError::Unavailable),
            Ordering::Release,
        );
        membership_error(error)
    }

    /// Registers and activates this Host. An expired registration gets a new epoch, which fences every
    /// claim of the previous one. The caller holds `start`.
    async fn join(&self, context: &NodeContext) -> Result<(), CoreError> {
        let Some(port) = self.port.as_ref() else {
            return Ok(());
        };
        let registration = self.registration.clone().ok_or_else(|| CoreError::Store {
            reason: "engine membership identity is missing".into(),
        })?;
        let recovery_started = Instant::now();
        let recovered = port
            .recover_stale(context, MAX_ENGINE_LIST_LIMIT)
            .await
            .map_err(|error| self.map_error(error))?;
        Metrics::engine_recovery(recovery_started.elapsed().as_secs_f64(), "engine");
        Metrics::engine_lease_recoveries(recovered.len());
        if !recovered.is_empty() {
            Metrics::engine_claim("recovered");
        }
        let registration_started = Instant::now();
        let lease = port
            .register(context, registration)
            .await
            .map_err(|error| self.map_error(error))?;
        let (lease, request_started) = if lease.state == EngineMembershipState::Starting {
            let activation_started = Instant::now();
            let activated = port
                .activate(
                    context,
                    EngineActivation {
                        instance_id: lease.instance_id.clone(),
                        epoch: lease.epoch,
                        expected_revision: lease.revision,
                    },
                )
                .await
                .map_err(|error| self.map_error(error))?;
            (activated, activation_started)
        } else {
            (lease, registration_started)
        };
        if !lease.is_ready() {
            return Err(CoreError::Store {
                reason: format!(
                    "engine membership did not become active: {:?}",
                    "<redacted>"
                ),
            });
        }
        let prior_deadline = self.lease.inspect(|previous| {
            previous
                .filter(|previous| {
                    previous.lease.epoch == lease.epoch
                        && previous.lease.expires_at == lease.expires_at
                })
                .map(|previous| previous.valid_until)
        });
        let guard = MembershipLeaseGuard::from_authority(
            lease.clone(),
            request_started,
            self.safety_margin_percent,
        )
        .map(|mut guard| {
            if let Some(prior_deadline) = prior_deadline {
                guard.valid_until = guard.valid_until.min(prior_deadline);
            }
            guard
        })
        .filter(|guard| guard.is_current(lease.epoch, Instant::now()))
        .ok_or_else(|| CoreError::Store {
            reason: "engine membership lease is inside its safety margin".into(),
        })?;
        self.epoch.store(lease.epoch, Ordering::Release);
        self.lease.replace(Some(guard));
        self.ready.store(true, Ordering::Release);
        self.authority_unavailable.store(false, Ordering::Release);
        Metrics::engine_membership("active");
        Ok(())
    }

    /// Joins again after the authority expired the lease. An idle Host receives no start that would do
    /// it, because it is not ready. A draining Host must stay out.
    async fn rejoin(&self, context: &NodeContext) {
        let _start = self.start.lock().await;
        if self.ready.load(Ordering::Acquire) || self.drain_started.lock().await.is_some() {
            return;
        }
        // A failure leaves the Host unready, and the next heartbeat tries again.
        let _ = self.join(context).await;
    }
}

impl Engine {
    pub(crate) async fn cluster_membership_status(&self) -> EngineClusterMembershipStatus {
        let (configured, self_state, self_epoch) = self.membership_status().await;
        let mut status = EngineClusterMembershipStatus {
            self_state: self_state.map(|state| {
                match state {
                    EngineMembershipState::Starting => "starting",
                    EngineMembershipState::Active => "active",
                    EngineMembershipState::Draining => "draining",
                    EngineMembershipState::Terminated => "terminated",
                    EngineMembershipState::Stale => "stale",
                }
                .to_owned()
            }),
            self_epoch,
            ..EngineClusterMembershipStatus::default()
        };
        let (Some(port), Some(registration)) = (
            self.membership.port.as_ref(),
            self.membership.registration.as_ref(),
        ) else {
            return status;
        };
        if !configured {
            return status;
        }

        status.self_owner_fingerprint = Some(EngineClusterMembershipStatus::instance_fingerprint(
            &registration.instance_id,
        ));

        let members = match TimeTimeout(
            Duration::from_secs(1),
            port.list(
                &NodeContext::new(),
                EngineMembershipQuery {
                    cluster_id: Some(registration.cluster_id.clone()),
                    states: Default::default(),
                    limit: MAX_ENGINE_LIST_LIMIT,
                },
            ),
        )
        .await
        {
            Ok(Ok(members)) => members,
            Err(_) => return status,
            Ok(Err(_)) => return status,
        };

        status.available = true;
        status.hosts_truncated = members.len() == MAX_ENGINE_LIST_LIMIT;
        status.count_membership_states(members.into_iter().map(|member| member.state));
        status.stale_claims_recent = Some(Metrics::node_claim_reclaims_recent());
        status
    }
}

impl Engine {
    fn map_membership_error(&self, error: EngineMembershipError) -> CoreError {
        self.membership.map_error(error)
    }

    pub(crate) async fn deployment_mutation_identity(&self) -> Option<DeploymentMutationIdentity> {
        if !self.has_current_membership().await {
            return None;
        }
        Some(DeploymentMutationIdentity {
            engine_instance_id: self.membership.instance_id.clone()?,
            engine_epoch: self.engine_epoch()?,
        })
    }

    pub(crate) async fn membership_status(
        &self,
    ) -> (bool, Option<EngineMembershipState>, Option<u64>) {
        let configured = self.membership.port.is_some();
        let (state, epoch) = self.membership.lease.inspect(|lease| {
            let state = lease.map(|lease| {
                if lease.lease.state == EngineMembershipState::Terminated {
                    return EngineMembershipState::Terminated;
                }
                let draining = lease.lease.state == EngineMembershipState::Draining;
                if lease.is_valid(Instant::now())
                    && (draining || self.membership.ready.load(Ordering::Acquire))
                {
                    lease.lease.state.clone()
                } else {
                    EngineMembershipState::Stale
                }
            });
            (state, lease.map(|lease| lease.lease.epoch))
        });
        (configured, state, epoch.or_else(|| self.engine_epoch()))
    }

    pub(crate) async fn has_current_membership(&self) -> bool {
        let Some(epoch) = self.engine_epoch() else {
            return false;
        };
        let current =
            self.membership.lease.inspect(|lease| {
                lease.is_some_and(|lease| lease.is_current(epoch, Instant::now()))
            }) && self.membership.ready.load(Ordering::Acquire);
        if !current {
            self.membership.ready.store(false, Ordering::Release);
        }
        current
    }

    pub(crate) fn membership_authority_unavailable(&self) -> bool {
        self.membership
            .authority_unavailable
            .load(Ordering::Acquire)
    }

    pub(super) fn engine_epoch(&self) -> Option<u64> {
        match self.membership.epoch.load(Ordering::Acquire) {
            0 => None,
            epoch => Some(epoch),
        }
    }

    pub(crate) async fn ensure_membership(&self, context: &NodeContext) -> Result<(), CoreError> {
        if self.membership.port.is_none() {
            return Ok(());
        }
        if self.membership.ready.load(Ordering::Acquire) && self.has_current_membership().await {
            return Ok(());
        }
        let _start = self.membership.start.lock().await;
        if self.membership.ready.load(Ordering::Acquire) && self.has_current_membership().await {
            return Ok(());
        }
        self.membership.join(context).await?;
        self.start_membership_heartbeat(context);
        Ok(())
    }

    async fn require_membership_for_commit(&self) -> Result<(), CoreError> {
        if self.membership.port.is_none() {
            return Ok(());
        }
        let permitted = self.membership.lease.inspect(|lease| {
            lease.is_some_and(|lease| {
                self.engine_epoch().is_some_and(|epoch| {
                    lease.permits_commit(epoch, Instant::now())
                        && (lease.lease.state == EngineMembershipState::Draining
                            || self.membership.ready.load(Ordering::Acquire))
                })
            })
        });
        if permitted {
            return Ok(());
        }
        Err(CoreError::Store {
            reason: "engine membership is not current; semantic commit rejected".into(),
        })
    }

    fn start_membership_heartbeat(&self, context: &NodeContext) {
        if self
            .membership
            .heartbeat_started
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        let Some(port) = self.membership.port.clone() else {
            return;
        };
        let Some(instance_id) = self.membership.instance_id.clone() else {
            return;
        };
        let membership = self.membership.clone();
        let active_claims = self.active_claims.clone();
        let claim_capacity = 1u32;
        let cancellation = context.cancellation.clone();
        let heartbeat_context = context.detached();
        tokio::spawn(async move {
            let mut ticker = TimeInterval(Duration::from_secs(1));
            ticker.set_missed_tick_behavior(TimeMissedTickBehavior::Delay);
            ticker.tick().await;
            loop {
                tokio::select! {
                    () = cancellation.cancelled() => break,
                    () = membership.stop.cancelled() => break,
                    _ = ticker.tick() => {
                        let current_epoch = membership.epoch.load(Ordering::Acquire);
                        if current_epoch == 0 {
                            break;
                        }
                        let in_flight = active_claims.len().unwrap_or_default() as u32;
                        let _change = membership.lease_change.lock().await;
                        if membership.stop.is_cancelled() {
                            break;
                        }
                        let request_started = Instant::now();
                        let heartbeat = port.heartbeat(
                            &heartbeat_context,
                            EngineHeartbeat {
                                instance_id: instance_id.clone(),
                                epoch: current_epoch,
                                available_capacity: claim_capacity.saturating_sub(in_flight),
                                in_flight,
                            },
                        );
                        let result = TimeTimeout(AUTHORITY_ANSWER_LIMIT, heartbeat)
                            .await
                            .unwrap_or(Err(EngineMembershipError::Unavailable));
                        match result {
                            Ok(updated) => {
                                Metrics::engine_heartbeat("succeeded");
                                membership.authority_unavailable.store(false, Ordering::Release);
                                Metrics::engine_membership(match &updated.state {
                                    EngineMembershipState::Starting => "starting",
                                    EngineMembershipState::Active => "active",
                                    EngineMembershipState::Draining => "draining",
                                    EngineMembershipState::Terminated => "terminated",
                                    EngineMembershipState::Stale => "stale",
                                });
                                let refreshed = MembershipLeaseGuard::from_authority(
                                    updated.clone(),
                                    request_started,
                                    membership.safety_margin_percent,
                                );
                                let current = refreshed
                                    .as_ref()
                                    .is_some_and(|guard| guard.is_current(updated.epoch, Instant::now()));
                                membership.epoch.store(updated.epoch, Ordering::Release);
                                membership.lease.replace(refreshed);
                                membership.ready.store(current, Ordering::Release);
                            }
                            Err(error) => {
                                let unavailable = matches!(
                                    &error,
                                    EngineMembershipError::Unavailable
                                );
                                Metrics::engine_heartbeat(if unavailable {
                                    "unavailable"
                                } else {
                                    "stale"
                                });
                                Metrics::engine_membership("stale");
                                membership.authority_unavailable.store(unavailable, Ordering::Release);
                                membership.ready.store(false, Ordering::Release);
                                if matches!(error, EngineMembershipError::StaleEpoch) {
                                    // Without an answer the Host stays out until the next heartbeat.
                                    let _ = TimeTimeout(
                                        AUTHORITY_ANSWER_LIMIT,
                                        membership.rejoin(&heartbeat_context),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
            }
            membership.heartbeat_started.store(false, Ordering::Release);
        });
    }

    pub(crate) async fn begin_membership_drain(
        &self,
        context: &NodeContext,
        deadline: Option<chrono::DateTime<chrono::Utc>>,
    ) -> Result<(), CoreError> {
        let Some(port) = self.membership.port.as_ref() else {
            return Ok(());
        };
        let _change = self.membership.lease_change.lock().await;
        let lease = self
            .membership
            .lease
            .inspect(|lease| lease.map(|lease| lease.lease.clone()));
        let Some(lease) = lease else {
            return Ok(());
        };
        let was_draining = lease.state == EngineMembershipState::Draining;
        if was_draining && deadline.is_none() {
            self.membership.ready.store(false, Ordering::Release);
            return Ok(());
        }
        let request_started = Instant::now();
        let updated = port
            .begin_drain(
                context,
                EngineDrainRequest {
                    instance_id: lease.instance_id.clone(),
                    epoch: lease.epoch,
                    expected_revision: lease.revision,
                    deadline_at: deadline,
                    idempotency_key: format!("drain:{}", lease.epoch),
                },
            )
            .await
            .map_err(|error| self.map_membership_error(error))?;
        let guard = MembershipLeaseGuard::from_authority(
            updated,
            request_started,
            self.membership.safety_margin_percent,
        );
        self.membership.lease.replace(guard);
        self.membership.ready.store(false, Ordering::Release);
        if !was_draining {
            *self.membership.drain_started.lock().await = Some(Instant::now());
            Metrics::engine_membership("draining");
            Metrics::engine_drain("started");
        }
        Ok(())
    }

    pub(crate) async fn terminate_membership(
        &self,
        context: &NodeContext,
    ) -> Result<(), CoreError> {
        let Some(port) = self.membership.port.as_ref() else {
            return Ok(());
        };
        self.membership.stop.cancel();
        let _change = self.membership.lease_change.lock().await;
        let lease = self
            .membership
            .lease
            .inspect(|lease| lease.map(|lease| lease.lease.clone()));
        let Some(lease) = lease else {
            return Ok(());
        };
        let updated = port
            .terminate(
                context,
                EngineTermination {
                    instance_id: lease.instance_id,
                    epoch: lease.epoch,
                    expected_revision: lease.revision,
                },
            )
            .await
            .map_err(|error| self.map_membership_error(error))?;
        self.membership
            .lease
            .replace(MembershipLeaseGuard::from_authority(
                updated,
                Instant::now(),
                self.membership.safety_margin_percent,
            ));
        self.membership.ready.store(false, Ordering::Release);
        self.membership.epoch.store(0, Ordering::Release);
        if let Some(started) = self.membership.drain_started.lock().await.take() {
            Metrics::engine_drain_seconds(started.elapsed().as_secs_f64());
        }
        Metrics::engine_membership("terminated");
        Metrics::engine_drain("completed");
        Ok(())
    }

    pub(crate) async fn require_current_membership_for_commit(&self) -> Result<(), CoreError> {
        self.require_membership_for_commit().await
    }
}

#[cfg(test)]
mod tests {
    use super::{EngineClusterMembershipStatus, MembershipLeaseGuard};
    use crate::contracts::ports::{EngineLease, EngineMembershipState};
    use chrono::{Duration as ChronoDuration, Utc};
    use std::time::{Duration, Instant};

    #[test]
    fn cluster_status_counts_membership_states_and_redacts_instance_identity() {
        // Arrange
        let mut status = EngineClusterMembershipStatus::default();
        let states = [
            EngineMembershipState::Starting,
            EngineMembershipState::Active,
            EngineMembershipState::Active,
            EngineMembershipState::Draining,
            EngineMembershipState::Terminated,
            EngineMembershipState::Stale,
        ];

        // Act
        status.count_membership_states(states);
        let fingerprint = EngineClusterMembershipStatus::instance_fingerprint(
            "sensitive-host-identity/process-boot-id",
        );

        // Assert
        assert_eq!(status.active_hosts, 2);
        assert_eq!(status.starting_hosts, 1);
        assert_eq!(status.draining_hosts, 1);
        assert_eq!(status.terminated_hosts, 1);
        assert_eq!(status.stale_hosts, 1);
        assert_eq!(status.stale_claims_recent, None);
        assert!(fingerprint.starts_with("sha256:"));
        assert!(!fingerprint.contains("sensitive-host-identity"));
        assert!(!fingerprint.contains("process-boot-id"));
    }

    #[test]
    fn membership_guard_uses_authority_duration_and_reserves_twenty_percent() {
        // Arrange
        let authority_now = Utc::now();
        let request_started = Instant::now();
        let lease = EngineLease {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            epoch: 4,
            revision: 2,
            state: EngineMembershipState::Active,
            authority_now,
            expires_at: authority_now + ChronoDuration::seconds(4),
            drain_deadline: None,
        };

        // Act
        let guard = MembershipLeaseGuard::from_authority(lease, request_started, 20)
            .expect("database lease duration is valid");

        // Assert
        assert_eq!(
            guard.valid_until,
            request_started + Duration::from_millis(3_200)
        );
        assert!(guard.is_current(4, request_started + Duration::from_secs(3)));
        assert!(!guard.is_current(4, request_started + Duration::from_millis(3_200)));
    }

    #[test]
    fn membership_guard_accepts_a_configured_safety_margin() {
        // Arrange
        let authority_now = Utc::now();
        let request_started = Instant::now();
        let lease = EngineLease {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            epoch: 5,
            revision: 3,
            state: EngineMembershipState::Active,
            authority_now,
            expires_at: authority_now + ChronoDuration::seconds(4),
            drain_deadline: None,
        };

        // Act
        let guard = MembershipLeaseGuard::from_authority(lease, request_started, 50)
            .expect("configured margin is valid");

        // Assert
        assert_eq!(guard.valid_until, request_started + Duration::from_secs(2));
    }

    #[test]
    fn draining_membership_can_commit_only_before_the_monotonic_guard_deadline() {
        // Arrange
        let authority_now = Utc::now();
        let request_started = Instant::now();
        let lease = EngineLease {
            cluster_id: "cluster".into(),
            instance_id: "host/boot".into(),
            epoch: 7,
            revision: 9,
            state: EngineMembershipState::Draining,
            authority_now,
            expires_at: authority_now + ChronoDuration::seconds(5),
            drain_deadline: None,
        };
        let guard = MembershipLeaseGuard::from_authority(lease, request_started, 20)
            .expect("database lease duration is valid");

        // Act
        let before_deadline = guard.permits_commit(7, request_started + Duration::from_secs(3));
        let after_deadline = guard.permits_commit(7, request_started + Duration::from_secs(4));

        // Assert
        assert!(before_deadline);
        assert!(!after_deadline);
        assert!(!guard.is_current(7, request_started));
    }
}
