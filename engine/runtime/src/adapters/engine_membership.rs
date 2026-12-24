use crate::contracts::ports::{
    EngineActivation, EngineDescriptor, EngineDrainRequest, EngineHeartbeat, EngineLease,
    EngineMembershipConfig, EngineMembershipError, EngineMembershipPort, EngineMembershipQuery,
    EngineMembershipState, EngineRegistration, EngineTermination, ExpiredEngineLease,
    MAX_ENGINE_LIST_LIMIT,
};
use crate::domain::context::{Clock, NodeContext};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;
use std::sync::MutexGuard as SyncMutexGuard;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct InMemoryEngineMembership {
    clock: Arc<dyn Clock>,
    config: EngineMembershipConfig,
    state: Arc<Mutex<MembershipState>>,
}

struct MembershipState {
    next_epoch: u64,
    members: BTreeMap<String, Member>,
}

struct Member {
    registration: EngineRegistration,
    epoch: u64,
    revision: u64,
    state: EngineMembershipState,
    authority_now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    drain_deadline: Option<DateTime<Utc>>,
    drain_idempotency_key: Option<String>,
    available_capacity: u32,
    in_flight: u32,
}

impl InMemoryEngineMembership {
    pub fn new(
        clock: Arc<dyn Clock>,
        config: EngineMembershipConfig,
    ) -> Result<Self, EngineMembershipError> {
        config.validate()?;
        Ok(Self {
            clock,
            config,
            state: Arc::new(Mutex::new(MembershipState {
                next_epoch: 0,
                members: BTreeMap::new(),
            })),
        })
    }

    fn lock(&self) -> Result<SyncMutexGuard<'_, MembershipState>, EngineMembershipError> {
        self.state
            .lock()
            .map_err(|_| EngineMembershipError::Unavailable)
    }

    fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    fn lease_for(member: &Member) -> EngineLease {
        EngineLease {
            cluster_id: member.registration.cluster_id.clone(),
            instance_id: member.registration.instance_id.clone(),
            epoch: member.epoch,
            revision: member.revision,
            state: member.state.clone(),
            authority_now: member.authority_now,
            expires_at: member.expires_at,
            drain_deadline: member.drain_deadline,
        }
    }

    fn descriptor_for(member: &Member) -> EngineDescriptor {
        EngineDescriptor {
            registration: member.registration.clone(),
            epoch: member.epoch,
            revision: member.revision,
            state: member.state.clone(),
            authority_now: member.authority_now,
            expires_at: member.expires_at,
            drain_deadline: member.drain_deadline,
            available_capacity: member.available_capacity,
            in_flight: member.in_flight,
        }
    }

    fn expire_members(state: &mut MembershipState, now: DateTime<Utc>) {
        for member in state.members.values_mut() {
            if matches!(
                member.state,
                EngineMembershipState::Starting
                    | EngineMembershipState::Active
                    | EngineMembershipState::Draining
            ) && member.expires_at <= now
            {
                member.state = EngineMembershipState::Stale;
                member.authority_now = now;
                member.revision = member.revision.saturating_add(1);
            }
        }
    }

    fn current<'a>(
        state: &'a mut MembershipState,
        instance_id: &str,
        epoch: u64,
        expected_revision: Option<u64>,
    ) -> Result<&'a mut Member, EngineMembershipError> {
        let member = state
            .members
            .get_mut(instance_id)
            .ok_or(EngineMembershipError::StaleEpoch)?;
        if member.epoch != epoch || member.state == EngineMembershipState::Stale {
            return Err(EngineMembershipError::StaleEpoch);
        }
        if expected_revision.is_some_and(|revision| revision != member.revision) {
            return Err(EngineMembershipError::Conflict(
                "engine membership revision changed".into(),
            ));
        }
        Ok(member)
    }

    fn refresh_lease(&self, member: &mut Member, now: DateTime<Utc>) -> EngineLease {
        member.authority_now = now;
        member.expires_at = now + self.config.lease();
        member.revision = member.revision.saturating_add(1);
        Self::lease_for(member)
    }
}

#[async_trait]
impl EngineMembershipPort for InMemoryEngineMembership {
    async fn register(
        &self,
        _context: &NodeContext,
        registration: EngineRegistration,
    ) -> Result<EngineLease, EngineMembershipError> {
        registration.validate()?;
        let now = self.now();
        let mut state = self.lock()?;
        Self::expire_members(&mut state, now);
        if let Some(member) = state.members.get(&registration.instance_id) {
            if member.registration != registration {
                return Err(EngineMembershipError::Conflict(
                    "engine instance_id is already registered with different data".into(),
                ));
            }
            // An expired member registers again with a new epoch, as with the PostgreSQL authority.
            if member.state != EngineMembershipState::Stale {
                return Ok(Self::lease_for(member));
            }
        }
        state.next_epoch = state.next_epoch.saturating_add(1).max(1);
        let member = Member {
            registration: registration.clone(),
            epoch: state.next_epoch,
            revision: 1,
            state: EngineMembershipState::Starting,
            authority_now: now,
            expires_at: now + self.config.lease(),
            drain_deadline: None,
            drain_idempotency_key: None,
            available_capacity: registration.claim_capacity,
            in_flight: 0,
        };
        let lease = Self::lease_for(&member);
        state.members.insert(registration.instance_id, member);
        Ok(lease)
    }

    async fn activate(
        &self,
        _context: &NodeContext,
        activation: EngineActivation,
    ) -> Result<EngineLease, EngineMembershipError> {
        let now = self.now();
        let mut state = self.lock()?;
        Self::expire_members(&mut state, now);
        let member = Self::current(
            &mut state,
            &activation.instance_id,
            activation.epoch,
            Some(activation.expected_revision),
        )?;
        if member.state != EngineMembershipState::Starting {
            return Err(EngineMembershipError::Conflict(
                "only a starting engine can be activated".into(),
            ));
        }
        member.state = EngineMembershipState::Active;
        Ok(self.refresh_lease(member, now))
    }

    async fn heartbeat(
        &self,
        _context: &NodeContext,
        heartbeat: EngineHeartbeat,
    ) -> Result<EngineLease, EngineMembershipError> {
        let now = self.now();
        let mut state = self.lock()?;
        Self::expire_members(&mut state, now);
        let member = Self::current(&mut state, &heartbeat.instance_id, heartbeat.epoch, None)?;
        if matches!(
            member.state,
            EngineMembershipState::Terminated | EngineMembershipState::Stale
        ) {
            return Err(EngineMembershipError::StaleEpoch);
        }
        member.available_capacity = heartbeat.available_capacity;
        member.in_flight = heartbeat.in_flight;
        Ok(self.refresh_lease(member, now))
    }

    async fn begin_drain(
        &self,
        _context: &NodeContext,
        request: EngineDrainRequest,
    ) -> Result<EngineLease, EngineMembershipError> {
        if request.idempotency_key.trim().is_empty() {
            return Err(EngineMembershipError::Validation(
                "engine drain requires an idempotency key".into(),
            ));
        }
        let now = self.now();
        let mut state = self.lock()?;
        Self::expire_members(&mut state, now);
        let member = state
            .members
            .get_mut(&request.instance_id)
            .ok_or(EngineMembershipError::StaleEpoch)?;
        if member.epoch != request.epoch || member.state == EngineMembershipState::Stale {
            return Err(EngineMembershipError::StaleEpoch);
        }
        if member.state == EngineMembershipState::Draining {
            if member.drain_idempotency_key.as_deref() == Some(request.idempotency_key.as_str()) {
                let requested = request
                    .deadline_at
                    .map_or(member.drain_deadline, |deadline| Some(deadline.max(now)));
                if requested < member.drain_deadline {
                    member.drain_deadline = requested;
                    member.revision = member.revision.saturating_add(1);
                }
                return Ok(Self::lease_for(member));
            }
            return Err(EngineMembershipError::Conflict(
                "engine is already draining".into(),
            ));
        }
        if member.revision != request.expected_revision {
            return Err(EngineMembershipError::Conflict(
                "engine membership revision changed".into(),
            ));
        }
        if member.state != EngineMembershipState::Active {
            return Err(EngineMembershipError::Conflict(
                "only an active engine can begin draining".into(),
            ));
        }
        let requested = request
            .deadline_at
            .unwrap_or_else(|| now + self.config.drain());
        member.state = EngineMembershipState::Draining;
        member.drain_deadline = Some(requested.max(now));
        member.drain_idempotency_key = Some(request.idempotency_key);
        Ok(self.refresh_lease(member, now))
    }

    async fn terminate(
        &self,
        _context: &NodeContext,
        termination: EngineTermination,
    ) -> Result<EngineLease, EngineMembershipError> {
        let now = self.now();
        let mut state = self.lock()?;
        Self::expire_members(&mut state, now);
        let member = Self::current(
            &mut state,
            &termination.instance_id,
            termination.epoch,
            Some(termination.expected_revision),
        )?;
        if member.state == EngineMembershipState::Terminated {
            return Ok(Self::lease_for(member));
        }
        member.state = EngineMembershipState::Terminated;
        member.authority_now = now;
        member.expires_at = now;
        member.revision = member.revision.saturating_add(1);
        Ok(Self::lease_for(member))
    }

    async fn list(
        &self,
        _context: &NodeContext,
        query: EngineMembershipQuery,
    ) -> Result<Vec<EngineDescriptor>, EngineMembershipError> {
        if query.limit == 0 || query.limit > MAX_ENGINE_LIST_LIMIT {
            return Err(EngineMembershipError::Validation(format!(
                "engine membership list limit must be between 1 and {MAX_ENGINE_LIST_LIMIT}"
            )));
        }
        let now = self.now();
        let mut state = self.lock()?;
        Self::expire_members(&mut state, now);
        Ok(state
            .members
            .values()
            .filter(|member| {
                query
                    .cluster_id
                    .as_deref()
                    .is_none_or(|cluster| cluster == member.registration.cluster_id)
                    && (query.states.is_empty() || query.states.contains(&member.state))
            })
            .take(query.limit)
            .map(Self::descriptor_for)
            .collect())
    }

    #[expect(
        clippy::needless_collect,
        reason = "Capture expired leases before expire_members mutates the membership state"
    )]
    async fn recover_stale(
        &self,
        _context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<ExpiredEngineLease>, EngineMembershipError> {
        if limit == 0 || limit > MAX_ENGINE_LIST_LIMIT {
            return Err(EngineMembershipError::Validation(format!(
                "engine recovery limit must be between 1 and {MAX_ENGINE_LIST_LIMIT}"
            )));
        }
        let now = self.now();
        let mut state = self.lock()?;
        let before = state
            .members
            .iter()
            .filter(|(_, member)| {
                matches!(
                    member.state,
                    EngineMembershipState::Starting
                        | EngineMembershipState::Active
                        | EngineMembershipState::Draining
                ) && member.expires_at <= now
            })
            .map(|(instance_id, member)| (instance_id.clone(), member.epoch, member.expires_at))
            .collect::<Vec<_>>();
        Self::expire_members(&mut state, now);
        Ok(before
            .into_iter()
            .take(limit)
            .map(|(instance_id, epoch, expired_at)| ExpiredEngineLease {
                instance_id,
                epoch,
                expired_at,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::adapters::engine_membership::InMemoryEngineMembership;
    use crate::contracts::ports::{ACTIVE_ACTIVE_ENGINE_CAPABILITY, ENGINE_CONTRACT_DIGEST};
    use crate::contracts::ports::{
        EngineActivation, EngineDrainRequest, EngineHeartbeat, EngineMembershipConfig,
        EngineMembershipError, EngineMembershipPort, EngineMembershipState, EngineRegistration,
        EngineTermination,
    };
    use crate::domain::context::Clock;
    use crate::domain::context::NodeContext;

    use chrono::Duration;
    use chrono::{DateTime, Utc};

    use std::sync::Arc;
    use std::sync::Mutex;

    struct TestClock(Mutex<DateTime<Utc>>);

    impl TestClock {
        fn new() -> Self {
            Self(Mutex::new(DateTime::UNIX_EPOCH))
        }

        fn advance(&self, duration: Duration) {
            let mut now = self.0.lock().expect("clock");
            *now += duration;
        }
    }

    impl Clock for TestClock {
        fn now(&self) -> DateTime<Utc> {
            *self.0.lock().expect("clock")
        }
    }

    fn registration(instance_id: &str, nonce: &str) -> EngineRegistration {
        EngineRegistration {
            cluster_id: "cluster".into(),
            instance_id: instance_id.into(),
            pod_uid: Some("pod".into()),
            process_boot_id: instance_id.rsplit('/').next().unwrap_or_default().into(),
            engine_version: "1.0.0".into(),
            contract_digest: ENGINE_CONTRACT_DIGEST.into(),
            capabilities: [ACTIVE_ACTIVE_ENGINE_CAPABILITY.into()]
                .into_iter()
                .collect(),
            claim_capacity: 4,
            registration_nonce: nonce.into(),
        }
    }

    fn membership(clock: Arc<TestClock>) -> InMemoryEngineMembership {
        InMemoryEngineMembership::new(clock, EngineMembershipConfig::default()).expect("adapter")
    }

    #[tokio::test]
    async fn registration_is_idempotent_and_epochs_are_monotonic() {
        let clock = Arc::new(TestClock::new());
        let adapter = membership(clock);
        let context = NodeContext::new();
        let first = adapter
            .register(&context, registration("pod/boot-1", "nonce-1"))
            .await
            .expect("register");
        let repeated = adapter
            .register(&context, registration("pod/boot-1", "nonce-1"))
            .await
            .expect("repeat");
        let second = adapter
            .register(&context, registration("pod/boot-2", "nonce-2"))
            .await
            .expect("register second");

        assert_eq!(first, repeated);
        assert!(second.epoch > first.epoch);
    }

    #[tokio::test]
    async fn activation_drain_and_termination_use_compare_and_set() {
        let clock = Arc::new(TestClock::new());
        let adapter = membership(clock);
        let context = NodeContext::new();
        let starting = adapter
            .register(&context, registration("pod/boot", "nonce"))
            .await
            .expect("register");
        let active = adapter
            .activate(
                &context,
                EngineActivation {
                    instance_id: starting.instance_id.clone(),
                    epoch: starting.epoch,
                    expected_revision: starting.revision,
                },
            )
            .await
            .expect("activate");
        let draining = adapter
            .begin_drain(
                &context,
                EngineDrainRequest {
                    instance_id: active.instance_id.clone(),
                    epoch: active.epoch,
                    expected_revision: active.revision,
                    deadline_at: None,
                    idempotency_key: "drain-1".into(),
                },
            )
            .await
            .expect("drain");
        let repeated = adapter
            .begin_drain(
                &context,
                EngineDrainRequest {
                    instance_id: draining.instance_id.clone(),
                    epoch: draining.epoch,
                    expected_revision: draining.revision,
                    deadline_at: None,
                    idempotency_key: "drain-1".into(),
                },
            )
            .await
            .expect("repeat drain");
        assert_eq!(draining, repeated);
        let shortened = adapter
            .begin_drain(
                &context,
                EngineDrainRequest {
                    instance_id: repeated.instance_id.clone(),
                    epoch: repeated.epoch,
                    expected_revision: repeated.revision,
                    deadline_at: Some(DateTime::UNIX_EPOCH + Duration::seconds(5)),
                    idempotency_key: "drain-1".into(),
                },
            )
            .await
            .expect("shorten drain");
        assert_eq!(
            shortened.drain_deadline,
            Some(DateTime::UNIX_EPOCH + Duration::seconds(5))
        );
        let extended = adapter
            .begin_drain(
                &context,
                EngineDrainRequest {
                    instance_id: shortened.instance_id.clone(),
                    epoch: shortened.epoch,
                    expected_revision: shortened.revision,
                    deadline_at: Some(DateTime::UNIX_EPOCH + Duration::seconds(60)),
                    idempotency_key: "drain-1".into(),
                },
            )
            .await
            .expect("ignore extension");
        assert_eq!(extended, shortened);

        let terminated = adapter
            .terminate(
                &context,
                EngineTermination {
                    instance_id: shortened.instance_id,
                    epoch: shortened.epoch,
                    expected_revision: shortened.revision,
                },
            )
            .await
            .expect("terminate");
        assert_eq!(terminated.state, EngineMembershipState::Terminated);
    }

    #[tokio::test]
    async fn expired_members_are_stale_and_recovery_is_bounded() {
        let clock = Arc::new(TestClock::new());
        let adapter = membership(clock.clone());
        let context = NodeContext::new();
        let lease = adapter
            .register(&context, registration("pod/boot", "nonce"))
            .await
            .expect("register");
        clock.advance(Duration::milliseconds(4_001));

        let recovered = adapter.recover_stale(&context, 1).await.expect("recover");
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].epoch, lease.epoch);
        assert_eq!(
            adapter
                .heartbeat(
                    &context,
                    EngineHeartbeat {
                        instance_id: lease.instance_id,
                        epoch: lease.epoch,
                        available_capacity: 1,
                        in_flight: 0,
                    },
                )
                .await,
            Err(EngineMembershipError::StaleEpoch)
        );
    }
}
