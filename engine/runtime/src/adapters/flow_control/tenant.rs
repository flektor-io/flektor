//! Persisted layout of tenant quota and usage state.
//!
//! One organization's state lives in one state scope:
//!
//! - a config key with the admin revision and the configured limits;
//! - one marker key per in-flight execution, created on admission and cleared on release;
//! - [`TENANT_SHARDS`] shard keys, each holding the running count, the current-minute starts, the
//!   hourly usage buckets, and the active activations hashed to it. An execution's counts live in
//!   the shard of its reference; each activation lives in the shard of its own activation key, so
//!   parallel nodes of one execution do not conflict on one shard;
//! - an admission key with shared counts, kept only while the effective limits configure a quota
//!   that needs one (concurrent executions, starts per minute, or concurrent activations).
//!
//! Admission and release of one execution change its marker, its shard, and the admission key when
//! present, in one atomic mutation; releasing or aborting an execution also clears its activations
//! from every shard that holds one, and an activation admitted before the activation shards existed
//! is found in the shard of its execution. Admission and release of one activation change only its
//! shard and the admission key when present. Executions in different shards therefore never conflict unless a
//! shared-count quota is configured, and no update encodes the set of in-flight executions.
//!
//! Every shard records the config revision it was written under. `configure_tenant_quota` rewrites
//! all shards and clears the admission key in the mutation that changes the limits, so an update
//! that read the previous limits conflicts instead of skipping a count. The admission key is rebuilt
//! from the shards the next time a shared-count quota needs it.
//!
//! A record in the previous single-entry layout is migrated on first access: its revision, limits,
//! in-flight executions, activations, starts window, and usage buckets move into the split layout in
//! one mutation that also clears it.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use hex::encode;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::time::sleep;

use crate::adapters::flow_control::{
    MAX_CAS_ATTEMPTS, STATE_NAMESPACE, StateBackedFlowControlStore, TENANT_CAS_IMMEDIATE_RETRIES,
    TENANT_USAGE_MAX_BUCKETS, TenantCasBackoff, digest_hex, is_conflict, validate_organization,
    window_start,
};
use crate::contracts::ports::{
    TenantQuotaConsumption, TenantQuotaExceeded, TenantQuotaKind, TenantQuotaLimits,
    TenantQuotaUsage, TenantUsageSnapshot, TenantUsageWindow,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{StateEntry, StateKey, StateMutation, StateOperation, StateScope};

/// Number of usage shards per organization. WP1 measured contention against this value.
pub(super) const TENANT_SHARDS: usize = 16;
const CONFIG_KEY: &str = "tenant-config";
const ADMISSION_KEY: &str = "tenant-admission";
const SHARD_KEY_PREFIX: &str = "tenant-shard-";
const MARKER_KEY_PREFIX: &str = "tenant-execution-";
const KEY_PAGE_SIZE: usize = 256;
const STARTS_WINDOW_MS: u64 = 60_000;

/// The single-entry layout written before PERF-20 WP2. Read only to migrate it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct TenantQuotaRecord {
    #[serde(default)]
    pub(super) revision: u64,
    #[serde(default)]
    pub(super) limits: Option<TenantQuotaLimits>,
    #[serde(default)]
    pub(super) executions: BTreeMap<String, TenantExecutionRecord>,
    #[serde(default)]
    pub(super) activations: BTreeMap<String, TenantActivationRecord>,
    #[serde(default)]
    pub(super) starts_window_start: Option<DateTime<Utc>>,
    #[serde(default)]
    pub(super) starts_window_count: u64,
    #[serde(default)]
    pub(super) usage_buckets: BTreeMap<i64, TenantUsageBucket>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct TenantUsageBucket {
    #[serde(default)]
    pub(super) started: u64,
    #[serde(default)]
    pub(super) succeeded: u64,
    #[serde(default)]
    pub(super) failed: u64,
    #[serde(default)]
    pub(super) activations: u64,
    #[serde(default)]
    pub(super) activation_millis: u64,
}

impl TenantUsageBucket {
    fn add(&mut self, other: &Self) {
        self.started = self.started.saturating_add(other.started);
        self.succeeded = self.succeeded.saturating_add(other.succeeded);
        self.failed = self.failed.saturating_add(other.failed);
        self.activations = self.activations.saturating_add(other.activations);
        self.activation_millis = self
            .activation_millis
            .saturating_add(other.activation_millis);
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct TenantExecutionRecord {
    pub(super) execution: ExecutionRef,
    pub(super) started_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct TenantActivationRecord {
    pub(super) execution: ExecutionRef,
    pub(super) started_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct TenantConfig {
    #[serde(default)]
    revision: u64,
    #[serde(default)]
    limits: Option<TenantQuotaLimits>,
}

impl TenantConfig {
    fn state_key() -> Result<StateKey, CoreError> {
        StateKey::extension(STATE_NAMESPACE, CONFIG_KEY)
    }
}

/// Starts counted in one starts-per-minute window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct StartsWindow {
    #[serde(default)]
    start: Option<DateTime<Utc>>,
    #[serde(default)]
    count: u64,
}

impl StartsWindow {
    fn current(&mut self, start: DateTime<Utc>) -> &mut u64 {
        if self.start != Some(start) {
            self.start = Some(start);
            self.count = 0;
        }
        &mut self.count
    }

    fn count_in(&self, start: DateTime<Utc>) -> u64 {
        if self.start == Some(start) {
            self.count
        } else {
            0
        }
    }

    fn remove_from(&mut self, start: DateTime<Utc>) {
        if self.start == Some(start) {
            self.count = self.count.saturating_sub(1);
        }
    }

    fn merge(&mut self, other: Self) {
        match (self.start, other.start) {
            (_, None) => {}
            (Some(current), Some(incoming)) if current == incoming => {
                self.count = self.count.saturating_add(other.count);
            }
            (Some(current), Some(incoming)) if current > incoming => {}
            _ => *self = other,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct TenantShard {
    #[serde(default)]
    config_revision: u64,
    #[serde(default)]
    running: u64,
    #[serde(default)]
    starts: StartsWindow,
    #[serde(default)]
    activations: BTreeMap<String, TenantActivationRecord>,
    #[serde(default)]
    usage_buckets: BTreeMap<i64, TenantUsageBucket>,
}

impl TenantShard {
    fn state_key(index: usize) -> Result<StateKey, CoreError> {
        StateKey::extension(STATE_NAMESPACE, format!("{SHARD_KEY_PREFIX}{index:02}"))
    }

    fn is_stored_at(key: &StateKey) -> bool {
        key.name.starts_with(SHARD_KEY_PREFIX)
    }

    /// Hashes an execution to its shard, so its admission and release use the same shard.
    fn index_of(execution: &ExecutionRef) -> usize {
        Self::index_of_hashed(&execution.canonical())
    }

    /// Hashes one activation to its shard, so parallel activations of an execution spread over shards.
    fn index_of_activation(execution: &ExecutionRef, activation_id: &str) -> usize {
        Self::index_of_hashed(&tenant_activation_key(execution, activation_id))
    }

    fn index_of_hashed(identity: &str) -> usize {
        usize::from(Sha256::digest(identity.as_bytes())[0]) % TENANT_SHARDS
    }

    /// Removes the activations of one execution and returns their start times.
    fn remove_activations_of(&mut self, execution: &ExecutionRef) -> Vec<DateTime<Utc>> {
        let keys = self
            .activations
            .iter()
            .filter(|(_, activation)| activation.execution == *execution)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        keys.iter()
            .filter_map(|key| self.activations.remove(key))
            .map(|activation| activation.started_at)
            .collect()
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct TenantAdmission {
    #[serde(default)]
    running: u64,
    #[serde(default)]
    starts: StartsWindow,
    #[serde(default)]
    activations: u64,
}

impl TenantAdmission {
    fn state_key() -> Result<StateKey, CoreError> {
        StateKey::extension(STATE_NAMESPACE, ADMISSION_KEY)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TenantExecutionMarker {
    started_at: DateTime<Utc>,
}

impl TenantExecutionMarker {
    fn state_key(execution: &ExecutionRef) -> Result<StateKey, CoreError> {
        let digest = Sha256::digest(execution.canonical().as_bytes());
        StateKey::extension(
            STATE_NAMESPACE,
            format!("{MARKER_KEY_PREFIX}{}", digest_hex(digest.as_ref())),
        )
    }

    fn is_stored_at(key: &StateKey) -> bool {
        key.name.starts_with(MARKER_KEY_PREFIX)
    }
}

/// A decoded value and the revision it was read at; revision 0 means the key does not exist.
#[derive(Clone, Debug, Default)]
struct Revisioned<T> {
    revision: i64,
    value: T,
}

impl<T: DeserializeOwned + Default> Revisioned<T> {
    fn decode(entry: Option<&StateEntry>) -> Result<Self, CoreError> {
        entry.map_or_else(
            || Ok(Self::default()),
            |entry| {
                Ok(Self {
                    revision: entry.revision,
                    value: decode_value(&entry.value)?,
                })
            },
        )
    }

    fn exists(&self) -> bool {
        self.revision > 0
    }
}

fn decode_value<T: DeserializeOwned>(value: &Value) -> Result<T, CoreError> {
    T::deserialize(value).map_err(|_error| CoreError::Store {
        reason: "invalid tenant quota record".into(),
    })
}

fn encode_value<T: Serialize>(value: &T) -> Result<Value, CoreError> {
    serde_json::to_value(value).map_err(|_error| CoreError::Store {
        reason: "tenant quota record encoding failed".into(),
    })
}

/// Returns whether the limits need a shared count across every shard of an organization.
fn needs_shared_counts(limits: &TenantQuotaLimits) -> bool {
    limits.max_concurrent_executions.is_some()
        || limits.max_starts_per_minute.is_some()
        || limits.max_concurrent_activations.is_some()
}

pub(super) fn tenant_activation_key(execution: &ExecutionRef, activation_id: &str) -> String {
    format!(
        "{}:{}",
        encode(execution.canonical()),
        encode(activation_id)
    )
}

pub(super) fn legacy_tenant_activation_key(
    execution: &ExecutionRef,
    activation_id: &str,
) -> String {
    format!("{}\0{activation_id}", execution.canonical())
}

fn usage_bucket_mut(
    buckets: &mut BTreeMap<i64, TenantUsageBucket>,
    event_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<&mut TenantUsageBucket> {
    let current_bucket = now.timestamp().div_euclid(3_600);
    let event_bucket = event_at.timestamp().div_euclid(3_600);
    usage_bucket_id_mut(buckets, event_bucket, current_bucket)
}

fn usage_bucket_id_mut(
    buckets: &mut BTreeMap<i64, TenantUsageBucket>,
    event_bucket: i64,
    current_bucket: i64,
) -> Option<&mut TenantUsageBucket> {
    let current_bucket = buckets
        .last_key_value()
        .map_or(current_bucket, |(latest_bucket, _)| {
            current_bucket.max(*latest_bucket)
        });
    let oldest_bucket = current_bucket - TENANT_USAGE_MAX_BUCKETS + 1;
    buckets.retain(|bucket, _| *bucket >= oldest_bucket && *bucket <= current_bucket);
    (event_bucket >= oldest_bucket && event_bucket <= current_bucket)
        .then(|| buckets.entry(event_bucket).or_default())
}

fn record_activation_duration(
    buckets: &mut BTreeMap<i64, TenantUsageBucket>,
    started_at: DateTime<Utc>,
    ended_at: DateTime<Utc>,
) {
    let start_millis = started_at.timestamp_millis();
    let end_millis = ended_at.timestamp_millis();
    if end_millis <= start_millis {
        return;
    }
    let current_bucket = ended_at.timestamp().div_euclid(3_600);
    let oldest_bucket = current_bucket - TENANT_USAGE_MAX_BUCKETS + 1;
    let first_bucket = (start_millis.div_euclid(3_600_000)).max(oldest_bucket);
    let last_bucket = ((end_millis - 1).div_euclid(3_600_000)).min(current_bucket);
    for bucket_id in first_bucket..=last_bucket {
        let bucket_start = bucket_id * 3_600_000;
        let overlap_start = start_millis.max(bucket_start);
        let overlap_end = end_millis.min(bucket_start + 3_600_000);
        let elapsed_millis = overlap_end.saturating_sub(overlap_start);
        if elapsed_millis <= 0 {
            continue;
        }
        if let Some(bucket) = usage_bucket_id_mut(buckets, bucket_id, current_bucket) {
            bucket.activation_millis = bucket
                .activation_millis
                .saturating_add(u64::try_from(elapsed_millis).unwrap_or_default());
        }
    }
}

fn activation_overlap_millis(
    started_at: DateTime<Utc>,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
) -> u64 {
    let overlap_start = started_at
        .timestamp_millis()
        .max(window_start.timestamp_millis());
    let overlap_end = window_end.timestamp_millis();
    u64::try_from(overlap_end.saturating_sub(overlap_start).max(0)).unwrap_or_default()
}

/// The pending change to an optional key.
#[derive(Clone, Debug)]
enum Write<T> {
    Keep,
    Set(T),
    Clear,
}

/// What a tenant state update decided after reading the current state.
enum TenantStep<T> {
    /// Return the value without writing.
    Done(T),
    /// Write the pending changes, then return the value.
    Write(T),
    /// Read every shard and run the update again; the admission key must be rebuilt.
    NeedAllShards,
}

/// The tenant state read for one update attempt, and the changes the update makes to it.
struct TenantView {
    legacy: Option<StateEntry>,
    config: Revisioned<TenantConfig>,
    config_write: bool,
    admission: Revisioned<Option<TenantAdmission>>,
    admission_write: Write<TenantAdmission>,
    shards: BTreeMap<usize, Revisioned<TenantShard>>,
    dirty_shards: BTreeSet<usize>,
    all_shards: bool,
    marker: Option<(StateKey, Revisioned<Option<TenantExecutionMarker>>)>,
    marker_write: Write<TenantExecutionMarker>,
}

impl TenantView {
    fn limits(&self, defaults: &TenantQuotaLimits) -> TenantQuotaLimits {
        self.config
            .value
            .limits
            .clone()
            .unwrap_or_else(|| defaults.clone())
    }

    /// Returns whether every loaded shard was written under the current config revision.
    fn is_current(&self) -> bool {
        self.shards.values().all(|shard| {
            !shard.exists() || shard.value.config_revision == self.config.value.revision
        })
    }

    fn marker(&self) -> Option<&TenantExecutionMarker> {
        self.marker
            .as_ref()
            .and_then(|(_, marker)| marker.value.as_ref())
    }

    fn create_marker(&mut self, marker: TenantExecutionMarker) {
        self.marker_write = Write::Set(marker);
    }

    fn clear_marker(&mut self) {
        self.marker_write = Write::Clear;
    }

    fn shard(&self, index: usize) -> Option<&TenantShard> {
        self.shards.get(&index).map(|shard| &shard.value)
    }

    fn shard_mut(&mut self, index: usize) -> &mut TenantShard {
        let revision = self.config.value.revision;
        self.dirty_shards.insert(index);
        let shard = &mut self.shards.entry(index).or_default().value;
        shard.config_revision = revision;
        shard
    }

    /// Returns the shared counts, rebuilding them from every shard when the key is missing.
    fn admission_or_rebuild(&self, starts_window: DateTime<Utc>) -> Option<TenantAdmission> {
        if let Some(admission) = &self.admission.value {
            return Some(admission.clone());
        }
        if !self.all_shards {
            return None;
        }
        let mut admission = TenantAdmission::default();
        for shard in self.shards.values() {
            admission.running = admission.running.saturating_add(shard.value.running);
            admission.activations = admission
                .activations
                .saturating_add(u64::try_from(shard.value.activations.len()).unwrap_or(u64::MAX));
            let starts = admission.starts.current(starts_window);
            *starts = starts.saturating_add(shard.value.starts.count_in(starts_window));
        }
        Some(admission)
    }

    /// Removes the activations of one execution from every loaded shard, returning where each
    /// was held and when it started.
    fn remove_activations_of(&mut self, execution: &ExecutionRef) -> Vec<(usize, DateTime<Utc>)> {
        let holders = self
            .shards
            .iter()
            .filter(|(_, shard)| {
                shard
                    .value
                    .activations
                    .values()
                    .any(|activation| activation.execution == *execution)
            })
            .map(|(index, _)| *index)
            .collect::<Vec<_>>();
        let mut removed = Vec::new();
        for index in holders {
            removed.extend(
                self.shard_mut(index)
                    .remove_activations_of(execution)
                    .into_iter()
                    .map(|started_at| (index, started_at)),
            );
        }
        removed
    }

    fn present_admission(&self) -> Option<TenantAdmission> {
        self.admission.value.clone()
    }

    fn set_admission(&mut self, admission: TenantAdmission) {
        self.admission_write = Write::Set(admission);
    }

    fn clear_admission(&mut self) {
        if self.admission.value.is_some() {
            self.admission_write = Write::Clear;
        }
    }

    fn set_config(&mut self, config: TenantConfig) {
        self.config.value = config;
        self.config_write = true;
    }

    fn operations(&self) -> Result<Vec<StateOperation>, CoreError> {
        let mut operations = Vec::new();
        if self.config_write {
            operations.push(StateOperation::Set {
                key: TenantConfig::state_key()?,
                value: encode_value(&self.config.value)?,
                expected_revision: Some(self.config.revision),
            });
        }
        for index in &self.dirty_shards {
            let shard = self.shards.get(index).ok_or_else(|| CoreError::Store {
                reason: "tenant quota shard is missing from the update".into(),
            })?;
            operations.push(StateOperation::Set {
                key: TenantShard::state_key(*index)?,
                value: encode_value(&shard.value)?,
                expected_revision: Some(shard.revision),
            });
        }
        match &self.admission_write {
            Write::Keep => {}
            Write::Set(admission) => operations.push(StateOperation::Set {
                key: TenantAdmission::state_key()?,
                value: encode_value(admission)?,
                expected_revision: Some(self.admission.revision),
            }),
            // A durable store keeps the revision of a removed key, which no reader can see. An empty
            // value keeps it readable, so the counts can be stored again later.
            Write::Clear => operations.push(StateOperation::Set {
                key: TenantAdmission::state_key()?,
                value: Value::Null,
                expected_revision: Some(self.admission.revision),
            }),
        }
        if let Some((key, marker)) = &self.marker {
            match &self.marker_write {
                Write::Keep => {}
                Write::Set(value) => operations.push(StateOperation::Set {
                    key: key.clone(),
                    value: encode_value(value)?,
                    // An absent marker can have a revision that no reader sees. The shard in the
                    // same mutation has its own expected revision and rejects a concurrent start.
                    expected_revision: marker.exists().then_some(marker.revision),
                }),
                Write::Clear => operations.push(StateOperation::Clear {
                    key: key.clone(),
                    expected_revision: Some(marker.revision),
                }),
            }
        }
        Ok(operations)
    }
}

/// Which shards an update reads besides the config and admission keys.
#[derive(Clone, Copy)]
enum ShardSelection<'a> {
    Execution(&'a ExecutionRef),
    ExecutionAndActivations(&'a ExecutionRef),
    Activation(&'a ExecutionRef, usize),
    All,
}

impl<'a> ShardSelection<'a> {
    /// Returns the execution whose marker the update reads, if any.
    fn marker_execution(&self) -> Option<&'a ExecutionRef> {
        match self {
            Self::Execution(execution) | Self::ExecutionAndActivations(execution) => {
                Some(execution)
            }
            Self::Activation(..) | Self::All => None,
        }
    }

    /// Returns the shards the update reads.
    fn shard_indexes(&self) -> Vec<usize> {
        match self {
            Self::Execution(execution) => vec![TenantShard::index_of(execution)],
            Self::Activation(execution, activation_shard) => {
                let execution_shard = TenantShard::index_of(execution);
                if execution_shard == *activation_shard {
                    vec![execution_shard]
                } else {
                    vec![execution_shard, *activation_shard]
                }
            }
            Self::ExecutionAndActivations(_) | Self::All => (0..TENANT_SHARDS).collect(),
        }
    }

    fn reads_every_shard(&self) -> bool {
        matches!(self, Self::ExecutionAndActivations(_) | Self::All)
    }
}

impl StateBackedFlowControlStore {
    async fn load_tenant_view(
        &self,
        context: &NodeContext,
        organization: &str,
        scope: &StateScope,
        selection: ShardSelection<'_>,
    ) -> Result<TenantView, CoreError> {
        let legacy_key = Self::tenant_state_key(organization)?;
        let config_key = TenantConfig::state_key()?;
        let admission_key = TenantAdmission::state_key()?;
        let shard_indexes = selection.shard_indexes();
        let marker_key = selection
            .marker_execution()
            .map(TenantExecutionMarker::state_key)
            .transpose()?;
        let mut keys = Vec::with_capacity(shard_indexes.len() + 4);
        keys.extend([
            legacy_key.clone(),
            config_key.clone(),
            admission_key.clone(),
        ]);
        for index in &shard_indexes {
            keys.push(TenantShard::state_key(*index)?);
        }
        if let Some(marker_key) = &marker_key {
            keys.push(marker_key.clone());
        }
        let entries = self.state.get_many(context, scope, &keys).await?;
        let mut shards = BTreeMap::new();
        for index in shard_indexes {
            let entry = entries.get(&TenantShard::state_key(index)?);
            shards.insert(index, Revisioned::decode(entry)?);
        }
        let marker = marker_key
            .map(|key| {
                Revisioned::<Option<TenantExecutionMarker>>::decode(entries.get(&key))
                    .map(|marker| (key, marker))
            })
            .transpose()?;
        Ok(TenantView {
            legacy: entries.get(&legacy_key).cloned(),
            config: Revisioned::decode(entries.get(&config_key))?,
            config_write: false,
            admission: Revisioned::decode(entries.get(&admission_key))?,
            admission_write: Write::Keep,
            shards,
            dirty_shards: BTreeSet::new(),
            all_shards: selection.reads_every_shard(),
            marker,
            marker_write: Write::Keep,
        })
    }

    /// Runs one compare-and-set update of an organization's tenant state, retrying on conflicts.
    async fn update_tenant_state<T, F>(
        &self,
        context: &NodeContext,
        organization: &str,
        selection: ShardSelection<'_>,
        mut update: F,
    ) -> Result<T, CoreError>
    where
        F: FnMut(&mut TenantView) -> Result<TenantStep<T>, CoreError>,
    {
        validate_organization(organization)?;
        let scope = Self::tenant_state_scope(organization);
        let mut backoff = TenantCasBackoff::new();
        let mut read_all_shards = selection.reads_every_shard();
        for attempt in 0..MAX_CAS_ATTEMPTS {
            let committed = self
                .try_update_tenant_state(
                    context,
                    organization,
                    &scope,
                    selection,
                    &mut read_all_shards,
                    &mut update,
                )
                .await?;
            if let Some(value) = committed {
                return Ok(value);
            }
            if attempt + 1 >= TENANT_CAS_IMMEDIATE_RETRIES && attempt + 1 < MAX_CAS_ATTEMPTS {
                sleep(backoff.next_delay(attempt)).await;
            }
        }
        Err(CoreError::ExecutionConflict)
    }

    /// Runs one attempt and returns `None` when it lost a conflict and must be retried.
    async fn try_update_tenant_state<T, F>(
        &self,
        context: &NodeContext,
        organization: &str,
        scope: &StateScope,
        selection: ShardSelection<'_>,
        read_all_shards: &mut bool,
        update: &mut F,
    ) -> Result<Option<T>, CoreError>
    where
        F: FnMut(&mut TenantView) -> Result<TenantStep<T>, CoreError>,
    {
        loop {
            let reads = if *read_all_shards && !selection.reads_every_shard() {
                ShardSelection::All
            } else {
                selection
            };
            let mut view = self
                .load_tenant_view(context, organization, scope, reads)
                .await?;
            if let Some(execution) = selection.marker_execution()
                && view.marker.is_none()
            {
                let key = TenantExecutionMarker::state_key(execution)?;
                let entries = self.state.get_many(context, scope, from_ref(&key)).await?;
                view.marker = Some((key.clone(), Revisioned::decode(entries.get(&key))?));
            }
            if view.legacy.is_some() {
                return self
                    .migrate_legacy_tenant_record(context, organization, scope)
                    .await
                    .map(|_| None);
            }
            if !view.is_current() {
                return Ok(None);
            }
            let value = match update(&mut view)? {
                TenantStep::Done(value) => return Ok(Some(value)),
                TenantStep::NeedAllShards if !*read_all_shards => {
                    *read_all_shards = true;
                    continue;
                }
                TenantStep::NeedAllShards => {
                    return Err(CoreError::Store {
                        reason: "tenant quota shared counts could not be rebuilt".into(),
                    });
                }
                TenantStep::Write(value) => value,
            };
            let operations = view.operations()?;
            if operations.is_empty() {
                return Ok(Some(value));
            }
            let mutation = StateMutation {
                scope: scope.clone(),
                operations,
                fencing_token: None,
            };
            return match self.state.apply_touched(context, mutation).await {
                Ok(_) => Ok(Some(value)),
                Err(error) if is_conflict(&error) => Ok(None),
                Err(error) => Err(error),
            };
        }
    }

    /// Moves a record in the single-entry layout into the split layout and clears it.
    ///
    /// Returns `false` when another update won the race; the caller retries.
    async fn migrate_legacy_tenant_record(
        &self,
        context: &NodeContext,
        organization: &str,
        scope: &StateScope,
    ) -> Result<bool, CoreError> {
        let view = self
            .load_tenant_view(context, organization, scope, ShardSelection::All)
            .await?;
        let Some(legacy_entry) = view.legacy.clone() else {
            return Ok(true);
        };
        let legacy: TenantQuotaRecord = decode_value(&legacy_entry.value)?;
        let mut config = view.config.value.clone();
        if !view.config.exists() {
            config = TenantConfig {
                revision: legacy.revision,
                limits: legacy.limits.clone(),
            };
        }
        let marker_keys = legacy
            .executions
            .values()
            .map(|record| TenantExecutionMarker::state_key(&record.execution))
            .collect::<Result<Vec<_>, _>>()?;
        let existing_markers = if marker_keys.is_empty() {
            BTreeMap::new()
        } else {
            self.state.get_many(context, scope, &marker_keys).await?
        };
        let mut shards = view
            .shards
            .iter()
            .map(|(index, shard)| (*index, shard.value.clone()))
            .collect::<BTreeMap<_, _>>();
        let mut operations = Vec::new();
        for (record, key) in legacy.executions.values().zip(marker_keys) {
            if existing_markers.contains_key(&key) {
                continue;
            }
            let shard = shards
                .entry(TenantShard::index_of(&record.execution))
                .or_default();
            shard.running = shard.running.saturating_add(1);
            operations.push(StateOperation::Set {
                key,
                value: encode_value(&TenantExecutionMarker {
                    started_at: record.started_at,
                })?,
                expected_revision: Some(0),
            });
        }
        for (key, activation) in legacy.activations {
            shards
                .entry(TenantShard::index_of(&activation.execution))
                .or_default()
                .activations
                .entry(key)
                .or_insert(activation);
        }
        let first_shard = shards.entry(0).or_default();
        for (bucket_id, bucket) in &legacy.usage_buckets {
            first_shard
                .usage_buckets
                .entry(*bucket_id)
                .or_default()
                .add(bucket);
        }
        first_shard.starts.merge(StartsWindow {
            start: legacy.starts_window_start,
            count: legacy.starts_window_count,
        });
        if !view.config.exists() {
            operations.push(StateOperation::Set {
                key: TenantConfig::state_key()?,
                value: encode_value(&config)?,
                expected_revision: Some(0),
            });
        }
        for (index, mut shard) in shards {
            shard.config_revision = config.revision;
            let revision = view.shards.get(&index).map_or(0, |shard| shard.revision);
            operations.push(StateOperation::Set {
                key: TenantShard::state_key(index)?,
                value: encode_value(&shard)?,
                expected_revision: Some(revision),
            });
        }
        if view.admission.value.is_some() {
            operations.push(StateOperation::Set {
                key: TenantAdmission::state_key()?,
                value: Value::Null,
                expected_revision: Some(view.admission.revision),
            });
        }
        operations.push(StateOperation::Clear {
            key: Self::tenant_state_key(organization)?,
            expected_revision: Some(legacy_entry.revision),
        });
        let mutation = StateMutation {
            scope: scope.clone(),
            operations,
            fencing_token: None,
        };
        match self.state.apply_touched(context, mutation).await {
            Ok(_) => Ok(true),
            Err(error) if is_conflict(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn admit_tenant_execution_state(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        defaults: &TenantQuotaLimits,
        now: DateTime<Utc>,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        defaults.validate()?;
        let shard_index = TenantShard::index_of(execution);
        let starts_window = window_start(now, STARTS_WINDOW_MS)?;
        self.update_tenant_state(
            context,
            organization,
            ShardSelection::Execution(execution),
            |view| {
                if view.marker().is_some() {
                    return Ok(TenantStep::Done(None));
                }
                let limits = view.limits(defaults);
                if needs_shared_counts(&limits) {
                    let Some(mut admission) = view.admission_or_rebuild(starts_window) else {
                        return Ok(TenantStep::NeedAllShards);
                    };
                    if let Some(limit) = limits.max_concurrent_executions
                        && admission.running >= u64::from(limit)
                    {
                        return Ok(TenantStep::Done(Some(TenantQuotaExceeded {
                            quota: TenantQuotaKind::MaxConcurrentExecutions,
                            limit,
                            retry_at: None,
                        })));
                    }
                    let starts = admission.starts.current(starts_window);
                    if let Some(limit) = limits.max_starts_per_minute
                        && *starts >= u64::from(limit)
                    {
                        return Ok(TenantStep::Done(Some(TenantQuotaExceeded {
                            quota: TenantQuotaKind::MaxStartsPerMinute,
                            limit,
                            retry_at: Some(starts_window + Duration::minutes(1)),
                        })));
                    }
                    *starts = starts.saturating_add(1);
                    admission.running = admission.running.saturating_add(1);
                    view.set_admission(admission);
                } else {
                    view.clear_admission();
                }
                let shard = view.shard_mut(shard_index);
                shard.running = shard.running.saturating_add(1);
                let starts = shard.starts.current(starts_window);
                *starts = starts.saturating_add(1);
                if let Some(bucket) = usage_bucket_mut(&mut shard.usage_buckets, now, now) {
                    bucket.started = bucket.started.saturating_add(1);
                }
                view.create_marker(TenantExecutionMarker { started_at: now });
                Ok(TenantStep::Write(None))
            },
        )
        .await
    }

    pub(super) async fn release_tenant_execution_state(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        succeeded: bool,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let shard_index = TenantShard::index_of(execution);
        self.update_tenant_state(
            context,
            organization,
            ShardSelection::ExecutionAndActivations(execution),
            |view| {
                if view.marker().is_none() {
                    return Ok(TenantStep::Done(()));
                }
                view.clear_marker();
                let activations = view.remove_activations_of(execution);
                for (index, started_at) in &activations {
                    let shard = view.shard_mut(*index);
                    record_activation_duration(&mut shard.usage_buckets, *started_at, now);
                }
                let shard = view.shard_mut(shard_index);
                shard.running = shard.running.saturating_sub(1);
                if let Some(bucket) = usage_bucket_mut(&mut shard.usage_buckets, now, now) {
                    if succeeded {
                        bucket.succeeded = bucket.succeeded.saturating_add(1);
                    } else {
                        bucket.failed = bucket.failed.saturating_add(1);
                    }
                }
                if let Some(mut admission) = view.present_admission() {
                    admission.running = admission.running.saturating_sub(1);
                    admission.activations = admission
                        .activations
                        .saturating_sub(u64::try_from(activations.len()).unwrap_or(u64::MAX));
                    view.set_admission(admission);
                }
                Ok(TenantStep::Write(()))
            },
        )
        .await
    }

    pub(super) async fn abort_tenant_execution_state(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let shard_index = TenantShard::index_of(execution);
        self.update_tenant_state(
            context,
            organization,
            ShardSelection::ExecutionAndActivations(execution),
            |view| {
                // A marker with another start time belongs to the start that created the execution.
                let Some(started_at) = view
                    .marker()
                    .map(|marker| marker.started_at)
                    .filter(|started_at| *started_at == now)
                else {
                    return Ok(TenantStep::Done(()));
                };
                let started_window = window_start(started_at, STARTS_WINDOW_MS)?;
                view.clear_marker();
                let shard = view.shard_mut(shard_index);
                shard.running = shard.running.saturating_sub(1);
                if let Some(bucket) = usage_bucket_mut(&mut shard.usage_buckets, started_at, now) {
                    bucket.started = bucket.started.saturating_sub(1);
                }
                shard.starts.remove_from(started_window);
                let activations = view.remove_activations_of(execution).len();
                if let Some(mut admission) = view.present_admission() {
                    admission.running = admission.running.saturating_sub(1);
                    admission.starts.remove_from(started_window);
                    admission.activations = admission
                        .activations
                        .saturating_sub(u64::try_from(activations).unwrap_or(u64::MAX));
                    view.set_admission(admission);
                }
                Ok(TenantStep::Write(()))
            },
        )
        .await
    }

    pub(super) async fn admit_tenant_activation_state(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        activation_id: &str,
        defaults: &TenantQuotaLimits,
        now: DateTime<Utc>,
    ) -> Result<Option<TenantQuotaExceeded>, CoreError> {
        defaults.validate()?;
        let activation_key = tenant_activation_key(execution, activation_id);
        let legacy_activation_key = legacy_tenant_activation_key(execution, activation_id);
        let execution_shard = TenantShard::index_of(execution);
        let shard_index = TenantShard::index_of_activation(execution, activation_id);
        let starts_window = window_start(now, STARTS_WINDOW_MS)?;
        self.update_tenant_state(
            context,
            organization,
            ShardSelection::Activation(execution, shard_index),
            |view| {
                if [shard_index, execution_shard].into_iter().any(|index| {
                    view.shard(index).is_some_and(|shard| {
                        shard.activations.contains_key(&activation_key)
                            || shard.activations.contains_key(&legacy_activation_key)
                    })
                }) {
                    return Ok(TenantStep::Done(None));
                }
                let limits = view.limits(defaults);
                if needs_shared_counts(&limits) {
                    let Some(mut admission) = view.admission_or_rebuild(starts_window) else {
                        return Ok(TenantStep::NeedAllShards);
                    };
                    if let Some(limit) = limits.max_concurrent_activations
                        && admission.activations >= u64::from(limit)
                    {
                        return Ok(TenantStep::Done(Some(TenantQuotaExceeded {
                            quota: TenantQuotaKind::MaxConcurrentActivations,
                            limit,
                            retry_at: None,
                        })));
                    }
                    admission.activations = admission.activations.saturating_add(1);
                    view.set_admission(admission);
                } else {
                    view.clear_admission();
                }
                let shard = view.shard_mut(shard_index);
                shard.activations.insert(
                    activation_key.clone(),
                    TenantActivationRecord {
                        execution: execution.clone(),
                        started_at: now,
                    },
                );
                if let Some(bucket) = usage_bucket_mut(&mut shard.usage_buckets, now, now) {
                    bucket.activations = bucket.activations.saturating_add(1);
                }
                Ok(TenantStep::Write(None))
            },
        )
        .await
    }

    pub(super) async fn release_tenant_activation_state(
        &self,
        context: &NodeContext,
        organization: &str,
        execution: &ExecutionRef,
        activation_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let activation_key = tenant_activation_key(execution, activation_id);
        let legacy_activation_key = legacy_tenant_activation_key(execution, activation_id);
        let execution_shard = TenantShard::index_of(execution);
        let activation_shard = TenantShard::index_of_activation(execution, activation_id);
        self.update_tenant_state(
            context,
            organization,
            ShardSelection::Activation(execution, activation_shard),
            |view| {
                let holder = [activation_shard, execution_shard]
                    .into_iter()
                    .find(|index| {
                        view.shard(*index).is_some_and(|shard| {
                            shard.activations.contains_key(&activation_key)
                                || shard.activations.contains_key(&legacy_activation_key)
                        })
                    });
                let Some(shard_index) = holder else {
                    return Ok(TenantStep::Done(()));
                };
                let shard = view.shard_mut(shard_index);
                let started_at = shard
                    .activations
                    .remove(&activation_key)
                    .into_iter()
                    .chain(shard.activations.remove(&legacy_activation_key))
                    .map(|activation| activation.started_at)
                    .min();
                if let Some(started_at) = started_at {
                    record_activation_duration(&mut shard.usage_buckets, started_at, now);
                }
                if let Some(mut admission) = view.present_admission() {
                    admission.activations = admission.activations.saturating_sub(1);
                    view.set_admission(admission);
                }
                Ok(TenantStep::Write(()))
            },
        )
        .await
    }

    pub(super) async fn configure_tenant_quota_state(
        &self,
        context: &NodeContext,
        organization: &str,
        expected_revision: u64,
        limits: &TenantQuotaLimits,
    ) -> Result<u64, CoreError> {
        limits.validate()?;
        self.update_tenant_state(context, organization, ShardSelection::All, |view| {
            let current = view.config.value.revision;
            if current != expected_revision {
                return Err(CoreError::AdminRevisionConflict {
                    expected: expected_revision,
                    actual: current,
                });
            }
            let revision = current.checked_add(1).ok_or(CoreError::AdminUnavailable)?;
            view.set_config(TenantConfig {
                revision,
                limits: Some(limits.clone()),
            });
            for index in 0..TENANT_SHARDS {
                view.shard_mut(index);
            }
            view.clear_admission();
            Ok(TenantStep::Write(revision))
        })
        .await
    }

    /// Reads the effective config, falling back to a record in the single-entry layout.
    async fn load_tenant_config(
        &self,
        context: &NodeContext,
        organization: &str,
    ) -> Result<(TenantConfig, Option<TenantQuotaRecord>), CoreError> {
        let scope = Self::tenant_state_scope(organization);
        let legacy_key = Self::tenant_state_key(organization)?;
        let config_key = TenantConfig::state_key()?;
        let entries = self
            .state
            .get_many(context, &scope, &[legacy_key.clone(), config_key.clone()])
            .await?;
        let legacy = entries
            .get(&legacy_key)
            .map(|entry| decode_value::<TenantQuotaRecord>(&entry.value))
            .transpose()?;
        let config = match (entries.get(&config_key), &legacy) {
            (Some(entry), _) => decode_value(&entry.value)?,
            (None, Some(record)) => TenantConfig {
                revision: record.revision,
                limits: record.limits.clone(),
            },
            (None, None) => TenantConfig::default(),
        };
        Ok((config, legacy))
    }

    pub(super) async fn load_tenant_quota_limits(
        &self,
        context: &NodeContext,
        organization: &str,
        defaults: &TenantQuotaLimits,
    ) -> Result<(u64, TenantQuotaLimits), CoreError> {
        validate_organization(organization)?;
        defaults.validate()?;
        let (config, _) = self.load_tenant_config(context, organization).await?;
        Ok((
            config.revision,
            config.limits.unwrap_or_else(|| defaults.clone()),
        ))
    }

    pub(super) async fn tenant_usage_snapshot(
        &self,
        context: &NodeContext,
        organization: &str,
        window: TenantUsageWindow,
        defaults: &TenantQuotaLimits,
        now: DateTime<Utc>,
    ) -> Result<TenantUsageSnapshot, CoreError> {
        validate_organization(organization)?;
        defaults.validate()?;
        let (usage_start, usage_end) = window.bounds(now)?;
        let scope = Self::tenant_state_scope(organization);
        let view = self
            .load_tenant_view(context, organization, &scope, ShardSelection::All)
            .await?;
        let legacy = view
            .legacy
            .as_ref()
            .map(|entry| decode_value::<TenantQuotaRecord>(&entry.value))
            .transpose()?;
        let config = match (&legacy, view.config.exists()) {
            (Some(record), false) => TenantConfig {
                revision: record.revision,
                limits: record.limits.clone(),
            },
            _ => view.config.value.clone(),
        };
        let current_start_window = window_start(now, STARTS_WINDOW_MS)?;
        let mut usage = UsageTotals::default();
        for shard in view.shards.values() {
            usage.add_source(
                &shard.value.usage_buckets,
                shard.value.running,
                shard.value.starts,
                &shard.value.activations,
                (usage_start, usage_end, current_start_window),
            );
        }
        if let Some(record) = &legacy {
            usage.add_source(
                &record.usage_buckets,
                u64::try_from(record.executions.len()).unwrap_or(u64::MAX),
                StartsWindow {
                    start: record.starts_window_start,
                    count: record.starts_window_count,
                },
                &record.activations,
                (usage_start, usage_end, current_start_window),
            );
        }
        let limits = config.limits.unwrap_or_else(|| defaults.clone());
        Ok(usage.snapshot(organization, window, (usage_start, usage_end), &limits))
    }

    pub(super) async fn remove_tenant_state(
        &self,
        context: &NodeContext,
        organization: &str,
    ) -> Result<(), CoreError> {
        validate_organization(organization)?;
        let scope = Self::tenant_state_scope(organization);
        let legacy_key = Self::tenant_state_key(organization)?;
        for _ in 0..MAX_CAS_ATTEMPTS {
            let keys = self.tenant_state_keys(context, &scope).await?;
            if keys.is_empty() {
                return Ok(());
            }
            let entries = self.state.get_many(context, &scope, &keys).await?;
            for (key, entry) in &entries {
                let active = if *key == legacy_key {
                    let record: TenantQuotaRecord = decode_value(&entry.value)?;
                    !record.executions.is_empty() || !record.activations.is_empty()
                } else if TenantShard::is_stored_at(key) {
                    let shard: TenantShard = decode_value(&entry.value)?;
                    shard.running > 0 || !shard.activations.is_empty()
                } else {
                    TenantExecutionMarker::is_stored_at(key)
                };
                if active {
                    return Err(CoreError::PolicyRejected {
                        reason: "tenant quota state still has active work".into(),
                    });
                }
            }
            let operations = entries
                .iter()
                .map(|(key, entry)| StateOperation::Clear {
                    key: key.clone(),
                    expected_revision: Some(entry.revision),
                })
                .collect::<Vec<_>>();
            if operations.is_empty() {
                return Ok(());
            }
            let mutation = StateMutation {
                scope: scope.clone(),
                operations,
                fencing_token: None,
            };
            match self.state.apply_touched(context, mutation).await {
                Ok(_) => return Ok(()),
                Err(error) if is_conflict(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(CoreError::ExecutionConflict)
    }

    async fn tenant_state_keys(
        &self,
        context: &NodeContext,
        scope: &StateScope,
    ) -> Result<Vec<StateKey>, CoreError> {
        let mut keys = Vec::new();
        let mut cursor: Option<StateKey> = None;
        loop {
            let page = self
                .state
                .list_keys(context, scope, cursor.as_ref(), KEY_PAGE_SIZE)
                .await?;
            keys.extend(page.keys);
            let Some(next) = page.next else {
                return Ok(keys);
            };
            cursor = Some(next);
        }
    }
}

/// Sums usage across shards and, before migration, a record in the single-entry layout.
#[derive(Default)]
struct UsageTotals {
    started: u64,
    succeeded: u64,
    failed: u64,
    activations: u64,
    activation_millis: u64,
    running: u64,
    active_activations: u64,
    starts_in_current_window: u64,
}

impl UsageTotals {
    fn add_source(
        &mut self,
        buckets: &BTreeMap<i64, TenantUsageBucket>,
        running: u64,
        starts: StartsWindow,
        activations: &BTreeMap<String, TenantActivationRecord>,
        (usage_start, usage_end, current_start_window): (
            DateTime<Utc>,
            DateTime<Utc>,
            DateTime<Utc>,
        ),
    ) {
        let start_bucket = usage_start.timestamp().div_euclid(3_600);
        let end_bucket = usage_end.timestamp().div_euclid(3_600);
        for (_, bucket) in buckets.range(start_bucket..end_bucket) {
            self.started = self.started.saturating_add(bucket.started);
            self.succeeded = self.succeeded.saturating_add(bucket.succeeded);
            self.failed = self.failed.saturating_add(bucket.failed);
            self.activations = self.activations.saturating_add(bucket.activations);
            self.activation_millis = self
                .activation_millis
                .saturating_add(bucket.activation_millis);
        }
        for activation in activations.values() {
            self.activation_millis =
                self.activation_millis
                    .saturating_add(activation_overlap_millis(
                        activation.started_at,
                        usage_start,
                        usage_end,
                    ));
        }
        self.running = self.running.saturating_add(running);
        self.active_activations = self
            .active_activations
            .saturating_add(u64::try_from(activations.len()).unwrap_or(u64::MAX));
        self.starts_in_current_window = self
            .starts_in_current_window
            .saturating_add(starts.count_in(current_start_window));
    }

    fn snapshot(
        self,
        organization: &str,
        window: TenantUsageWindow,
        (usage_start, usage_end): (DateTime<Utc>, DateTime<Utc>),
        limits: &TenantQuotaLimits,
    ) -> TenantUsageSnapshot {
        TenantUsageSnapshot {
            organization: organization.to_owned(),
            window,
            window_start: usage_start,
            window_end: usage_end,
            executions_started: self.started,
            executions_running: self.running,
            executions_succeeded: self.succeeded,
            executions_failed: self.failed,
            activations: self.activations,
            activation_seconds: StdDuration::from_millis(self.activation_millis).as_secs_f64(),
            quotas: TenantQuotaConsumption {
                max_concurrent_executions: limits.max_concurrent_executions.map(|limit| {
                    TenantQuotaUsage {
                        used: self.running,
                        limit,
                    }
                }),
                max_starts_per_minute: limits.max_starts_per_minute.map(|limit| TenantQuotaUsage {
                    used: self.starts_in_current_window,
                    limit,
                }),
                max_concurrent_activations: limits.max_concurrent_activations.map(|limit| {
                    TenantQuotaUsage {
                        used: self.active_activations,
                        limit,
                    }
                }),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::mem::take;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use chrono::{DateTime, Utc};

    use crate::adapters::flow_control::StateBackedFlowControlStore;
    use crate::adapters::flow_control::tenant::{
        TENANT_SHARDS, TenantExecutionMarker, TenantExecutionRecord, TenantQuotaRecord,
        TenantShard, TenantUsageBucket,
    };
    use crate::contracts::ports::{
        FlowControlStorePort, StateStorePort, TenantQuotaLimits, TenantUsageWindow,
    };
    use crate::domain::context::{ExecutionRef, NodeContext};
    use crate::domain::error::CoreError;
    use crate::domain::state::{
        HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage,
        StateLookup, StateMutation, StateOperation, StateScope,
    };
    use crate::local::volatile::VolatileStateStore;

    const ORGANIZATION: &str = "org-split";

    /// Records the keys every committed mutation touched, over a volatile store.
    struct RecordingState {
        inner: Arc<VolatileStateStore>,
        mutations: Mutex<Vec<Vec<String>>>,
    }

    impl RecordingState {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: VolatileStateStore::new(),
                mutations: Mutex::new(Vec::new()),
            })
        }

        fn take_mutations(&self) -> Vec<Vec<String>> {
            take(&mut *self.mutations.lock().expect("mutation log"))
        }
    }

    #[async_trait]
    impl StateStorePort for RecordingState {
        async fn load_state(
            &self,
            context: &NodeContext,
            scope: &StateScope,
            hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            self.inner.load_state(context, scope, hydration).await
        }

        async fn fetch(
            &self,
            context: &NodeContext,
            scope: &StateScope,
            key: &StateKey,
            revision: i64,
        ) -> Result<StateLookup, CoreError> {
            self.inner.fetch(context, scope, key, revision).await
        }

        async fn get(
            &self,
            context: &NodeContext,
            scope: &StateScope,
            key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            self.inner.get(context, scope, key).await
        }

        async fn get_many(
            &self,
            context: &NodeContext,
            scope: &StateScope,
            keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            self.inner.get_many(context, scope, keys).await
        }

        async fn list_keys(
            &self,
            context: &NodeContext,
            scope: &StateScope,
            after: Option<&StateKey>,
            limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            self.inner.list_keys(context, scope, after, limit).await
        }

        async fn apply(
            &self,
            context: &NodeContext,
            mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            let keys = mutation
                .operations
                .iter()
                .filter_map(StateOperation::key)
                .map(|key| key.name.clone())
                .collect::<Vec<_>>();
            let commit = self.inner.apply(context, mutation).await?;
            self.mutations.lock().expect("mutation log").push(keys);
            Ok(commit)
        }
    }

    fn execution(index: usize) -> ExecutionRef {
        ExecutionRef::new(format!("split-{index}"), "run").expect("execution reference")
    }

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(seconds, 0).expect("fixture time")
    }

    /// Returns two executions that hash to different shards.
    fn executions_in_two_shards() -> (ExecutionRef, ExecutionRef) {
        let first = execution(0);
        let second = (1..64)
            .map(execution)
            .find(|candidate| TenantShard::index_of(candidate) != TenantShard::index_of(&first))
            .expect("an execution in another shard");
        (first, second)
    }

    async fn running(store: &StateBackedFlowControlStore, now: DateTime<Utc>) -> u64 {
        store
            .get_tenant_usage(
                &NodeContext::new(),
                ORGANIZATION,
                TenantUsageWindow::Hour,
                &TenantQuotaLimits::default(),
                now,
            )
            .await
            .expect("tenant usage")
            .executions_running
    }

    #[tokio::test]
    async fn admission_and_release_without_shared_quotas_touch_only_the_marker_and_its_shard() {
        // Arrange
        let state = RecordingState::new();
        let store = StateBackedFlowControlStore::new(state.clone());
        let context = NodeContext::new();
        let (first, second) = executions_in_two_shards();
        let defaults = TenantQuotaLimits::default();

        // Act
        for reference in [&first, &second] {
            store
                .admit_tenant_execution(&context, ORGANIZATION, reference, &defaults, at(100))
                .await
                .expect("admission");
        }
        store
            .release_tenant_execution(&context, ORGANIZATION, &first, true, at(101))
            .await
            .expect("release");
        let mutations = state.take_mutations();

        // Assert
        let shard = |reference: &ExecutionRef| {
            TenantShard::state_key(TenantShard::index_of(reference))
                .expect("shard key")
                .name
        };
        let marker = |reference: &ExecutionRef| {
            TenantExecutionMarker::state_key(reference)
                .expect("marker key")
                .name
        };
        assert_eq!(
            mutations,
            vec![
                vec![shard(&first), marker(&first)],
                vec![shard(&second), marker(&second)],
                vec![shard(&first), marker(&first)],
            ]
        );
        assert_ne!(shard(&first), shard(&second));
    }

    fn activations_in_two_shards(reference: &ExecutionRef) -> (String, String) {
        let first = "activation-0".to_string();
        let second = (1..64)
            .map(|index| format!("activation-{index}"))
            .find(|candidate| {
                TenantShard::index_of_activation(reference, candidate)
                    != TenantShard::index_of_activation(reference, &first)
            })
            .expect("an activation in another shard");
        (first, second)
    }

    #[tokio::test]
    async fn parallel_activations_of_one_execution_write_their_own_shards() {
        // Arrange
        let state = RecordingState::new();
        let store = StateBackedFlowControlStore::new(state.clone());
        let context = NodeContext::new();
        let reference = execution(0);
        let (first, second) = activations_in_two_shards(&reference);
        let defaults = TenantQuotaLimits::default();

        // Act
        for activation in [&first, &second] {
            store
                .admit_tenant_activation(
                    &context,
                    ORGANIZATION,
                    &reference,
                    activation,
                    &defaults,
                    at(100),
                )
                .await
                .expect("activation admission");
        }
        let mutations = state.take_mutations();

        // Assert
        let shard = |activation: &str| {
            TenantShard::state_key(TenantShard::index_of_activation(&reference, activation))
                .expect("shard key")
                .name
        };
        assert_eq!(mutations, vec![vec![shard(&first)], vec![shard(&second)]]);
        assert_ne!(shard(&first), shard(&second));
    }

    #[tokio::test]
    async fn releasing_an_execution_clears_activations_held_in_other_shards() {
        // Arrange
        let store = StateBackedFlowControlStore::new(VolatileStateStore::new());
        let context = NodeContext::new();
        let reference = execution(0);
        let (first, second) = activations_in_two_shards(&reference);
        let defaults = TenantQuotaLimits::default();
        store
            .admit_tenant_execution(&context, ORGANIZATION, &reference, &defaults, at(44_100))
            .await
            .expect("execution admission");
        for activation in [&first, &second] {
            store
                .admit_tenant_activation(
                    &context,
                    ORGANIZATION,
                    &reference,
                    activation,
                    &defaults,
                    at(44_100),
                )
                .await
                .expect("activation admission");
        }
        store
            .release_tenant_activation(&context, ORGANIZATION, &reference, &first, at(44_101))
            .await
            .expect("activation release");

        // Act
        store
            .release_tenant_execution(&context, ORGANIZATION, &reference, true, at(44_103))
            .await
            .expect("execution release");
        let usage = store
            .get_tenant_usage(
                &context,
                ORGANIZATION,
                TenantUsageWindow::Hour,
                &defaults,
                at(50_000),
            )
            .await
            .expect("tenant usage");
        let readmitted = store
            .admit_tenant_activation(
                &context,
                ORGANIZATION,
                &reference,
                &second,
                &defaults,
                at(44_105),
            )
            .await
            .expect("readmission");

        // Assert
        assert_eq!(usage.executions_running, 0);
        assert_eq!(usage.activations, 2);
        assert!((usage.activation_seconds - 4.0).abs() < 1e-6);
        assert!(readmitted.is_none());
    }

    #[tokio::test]
    async fn repeated_admission_of_one_execution_counts_it_once() {
        // Arrange
        let store = StateBackedFlowControlStore::new(VolatileStateStore::new());
        let context = NodeContext::new();
        let reference = execution(1);
        let defaults = TenantQuotaLimits::default();

        // Act
        let first = store
            .admit_tenant_execution(&context, ORGANIZATION, &reference, &defaults, at(100))
            .await;
        let repeated = store
            .admit_tenant_execution(&context, ORGANIZATION, &reference, &defaults, at(110))
            .await;
        let usage = store
            .get_tenant_usage(
                &context,
                ORGANIZATION,
                TenantUsageWindow::Hour,
                &defaults,
                at(3_600),
            )
            .await
            .expect("tenant usage");

        // Assert
        assert!(matches!(first, Ok(None)));
        assert!(matches!(repeated, Ok(None)));
        assert_eq!(usage.executions_started, 1);
        assert_eq!(usage.executions_running, 1);
    }

    #[tokio::test]
    async fn concurrency_quota_stays_exact_under_64_concurrent_admissions() {
        // Arrange
        let store = StateBackedFlowControlStore::new(VolatileStateStore::new());
        let context = NodeContext::new();
        let limits = TenantQuotaLimits {
            max_concurrent_executions: Some(10),
            ..TenantQuotaLimits::default()
        };
        store
            .configure_tenant_quota(&context, ORGANIZATION, 0, &limits)
            .await
            .expect("configure quota");
        let tasks = (0..64)
            .map(|index| {
                let store = store.clone();
                tokio::spawn(async move {
                    store
                        .admit_tenant_execution(
                            &NodeContext::new(),
                            ORGANIZATION,
                            &execution(index),
                            &TenantQuotaLimits::default(),
                            at(100),
                        )
                        .await
                })
            })
            .collect::<Vec<_>>();

        // Act
        let mut granted = 0;
        let mut denied = 0;
        for task in tasks {
            match task.await.expect("admission task").expect("admission") {
                None => granted += 1,
                Some(_) => denied += 1,
            }
        }

        // Assert
        assert_eq!((granted, denied), (10, 54));
        assert_eq!(running(&store, at(100)).await, 10);
    }

    #[tokio::test]
    async fn enabling_shared_quotas_counts_executions_admitted_before_the_change() {
        // Arrange
        let store = StateBackedFlowControlStore::new(VolatileStateStore::new());
        let context = NodeContext::new();
        let defaults = TenantQuotaLimits::default();
        for index in 0..3 {
            store
                .admit_tenant_execution(
                    &context,
                    ORGANIZATION,
                    &execution(index),
                    &defaults,
                    at(100),
                )
                .await
                .expect("admission without quotas");
        }
        let limits = TenantQuotaLimits {
            max_concurrent_executions: Some(3),
            max_starts_per_minute: Some(4),
            ..TenantQuotaLimits::default()
        };
        store
            .configure_tenant_quota(&context, ORGANIZATION, 0, &limits)
            .await
            .expect("configure quota");

        // Act
        let over_concurrency = store
            .admit_tenant_execution(&context, ORGANIZATION, &execution(3), &defaults, at(101))
            .await
            .expect("concurrency decision");
        store
            .release_tenant_execution(&context, ORGANIZATION, &execution(0), true, at(102))
            .await
            .expect("release");
        let after_release = store
            .admit_tenant_execution(&context, ORGANIZATION, &execution(3), &defaults, at(103))
            .await
            .expect("admission after release");
        store
            .release_tenant_execution(&context, ORGANIZATION, &execution(1), true, at(104))
            .await
            .expect("second release");
        let over_rate = store
            .admit_tenant_execution(&context, ORGANIZATION, &execution(4), &defaults, at(105))
            .await
            .expect("rate decision");

        // Assert
        assert_eq!(
            over_concurrency.map(|exceeded| exceeded.quota.name()),
            Some("maxConcurrentExecutions")
        );
        assert!(after_release.is_none());
        assert_eq!(
            over_rate.map(|exceeded| exceeded.quota.name()),
            Some("maxStartsPerMinute")
        );
    }

    #[tokio::test]
    async fn configuring_limits_rewrites_every_shard_and_drops_the_shared_counts() {
        // Arrange
        let state = RecordingState::new();
        let store = StateBackedFlowControlStore::new(state.clone());
        let context = NodeContext::new();
        let limits = TenantQuotaLimits {
            max_concurrent_executions: Some(5),
            ..TenantQuotaLimits::default()
        };
        store
            .configure_tenant_quota(&context, ORGANIZATION, 0, &limits)
            .await
            .expect("first configuration");
        store
            .admit_tenant_execution(
                &context,
                ORGANIZATION,
                &execution(1),
                &TenantQuotaLimits::default(),
                at(100),
            )
            .await
            .expect("admission");
        state.take_mutations();

        // Act
        let revision = store
            .configure_tenant_quota(&context, ORGANIZATION, 1, &TenantQuotaLimits::default())
            .await
            .expect("second configuration");
        let mutations = state.take_mutations();

        // Assert
        assert_eq!(revision, 2);
        let keys = &mutations[0];
        let shard_writes = keys
            .iter()
            .filter(|key| key.starts_with("tenant-shard-"))
            .count();
        assert_eq!(shard_writes, TENANT_SHARDS);
        assert!(keys.iter().any(|key| key == "tenant-config"));
        assert!(keys.iter().any(|key| key == "tenant-admission"));
        assert_eq!(running(&store, at(100)).await, 1);
    }

    #[tokio::test]
    async fn single_entry_record_migrates_with_its_executions_usage_and_quota() {
        // Arrange
        let state = VolatileStateStore::new();
        let store = StateBackedFlowControlStore::new(state.clone());
        let context = NodeContext::new();
        let started_at = at(7_200);
        let executions = (0..3).map(execution).collect::<Vec<_>>();
        let record = TenantQuotaRecord {
            revision: 4,
            limits: Some(TenantQuotaLimits {
                max_concurrent_executions: Some(3),
                ..TenantQuotaLimits::default()
            }),
            executions: executions
                .iter()
                .map(|reference| {
                    (
                        reference.canonical(),
                        TenantExecutionRecord {
                            execution: reference.clone(),
                            started_at,
                        },
                    )
                })
                .collect(),
            usage_buckets: BTreeMap::from([(
                2,
                TenantUsageBucket {
                    started: 5,
                    succeeded: 2,
                    ..TenantUsageBucket::default()
                },
            )]),
            ..TenantQuotaRecord::default()
        };
        let scope = StateBackedFlowControlStore::tenant_state_scope(ORGANIZATION);
        let legacy_key =
            StateBackedFlowControlStore::tenant_state_key(ORGANIZATION).expect("legacy key");
        state
            .apply(
                &context,
                StateMutation {
                    scope: scope.clone(),
                    operations: vec![StateOperation::Set {
                        key: legacy_key.clone(),
                        value: serde_json::to_value(&record).expect("legacy record JSON"),
                        expected_revision: Some(0),
                    }],
                    fencing_token: None,
                },
            )
            .await
            .expect("seed the single-entry record");
        let defaults = TenantQuotaLimits::default();
        let usage_before = store
            .get_tenant_usage(
                &context,
                ORGANIZATION,
                TenantUsageWindow::Day,
                &defaults,
                at(10_800),
            )
            .await
            .expect("usage before migration");

        // Act
        let denied = store
            .admit_tenant_execution(&context, ORGANIZATION, &execution(9), &defaults, at(10_800))
            .await
            .expect("admission at the migrated quota");
        let usage_after = store
            .get_tenant_usage(
                &context,
                ORGANIZATION,
                TenantUsageWindow::Day,
                &defaults,
                at(10_800),
            )
            .await
            .expect("usage after migration");
        store
            .release_tenant_execution(&context, ORGANIZATION, &executions[0], true, at(10_801))
            .await
            .expect("release a migrated execution");
        let quota = store
            .load_tenant_quota(&context, ORGANIZATION, &defaults)
            .await
            .expect("migrated quota");

        // Assert
        assert_eq!(
            denied.map(|exceeded| exceeded.quota.name()),
            Some("maxConcurrentExecutions")
        );
        assert_eq!(usage_before, usage_after);
        assert_eq!(usage_after.executions_running, 3);
        assert_eq!(usage_after.executions_started, 5);
        assert_eq!(running(&store, at(10_801)).await, 2);
        assert_eq!(quota.revision, 4);
        assert!(
            state
                .get(&context, &scope, &legacy_key)
                .await
                .expect("legacy lookup")
                .is_none()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_workers_progress_after_a_large_single_entry_record_migrates() {
        // Arrange
        let state = VolatileStateStore::new();
        let store = StateBackedFlowControlStore::new(state.clone());
        let context = NodeContext::new();
        let record = TenantQuotaRecord {
            executions: (0..1_000)
                .map(|index| {
                    let reference =
                        ExecutionRef::new(format!("seed-{index}"), "run").expect("seed reference");
                    (
                        reference.canonical(),
                        TenantExecutionRecord {
                            execution: reference,
                            started_at: at(100),
                        },
                    )
                })
                .collect(),
            ..TenantQuotaRecord::default()
        };
        state
            .apply(
                &context,
                StateMutation {
                    scope: StateBackedFlowControlStore::tenant_state_scope(ORGANIZATION),
                    operations: vec![StateOperation::Set {
                        key: StateBackedFlowControlStore::tenant_state_key(ORGANIZATION)
                            .expect("legacy key"),
                        value: serde_json::to_value(&record).expect("legacy record JSON"),
                        expected_revision: Some(0),
                    }],
                    fencing_token: None,
                },
            )
            .await
            .expect("seed the single-entry record");
        let tasks = (0..4)
            .map(|worker| {
                let store = store.clone();
                tokio::spawn(async move {
                    let context = NodeContext::new();
                    let defaults = TenantQuotaLimits::default();
                    let mut failures = 0_u32;
                    for cycle in 0..200 {
                        let reference = execution(10_000 + worker * 1_000 + cycle);
                        if store
                            .admit_tenant_execution(
                                &context,
                                ORGANIZATION,
                                &reference,
                                &defaults,
                                at(100),
                            )
                            .await
                            .is_err()
                        {
                            failures += 1;
                        }
                        let mut released = false;
                        for _ in 0..50 {
                            match store
                                .release_tenant_execution(
                                    &context,
                                    ORGANIZATION,
                                    &reference,
                                    true,
                                    at(100),
                                )
                                .await
                            {
                                Ok(()) => {
                                    released = true;
                                    break;
                                }
                                Err(_) => failures += 1,
                            }
                        }
                        assert!(released, "release never succeeded");
                    }
                    failures
                })
            })
            .collect::<Vec<_>>();

        // Act
        let mut failures = 0;
        for task in tasks {
            failures += task.await.expect("worker");
        }

        // Assert
        assert_eq!(running(&store, at(100)).await, 1_000);
        assert!(failures < 800, "failures: {failures}");
    }

    #[tokio::test]
    async fn offboarding_clears_every_tenant_key() {
        // Arrange
        let state = VolatileStateStore::new();
        let store = StateBackedFlowControlStore::new(state.clone());
        let context = NodeContext::new();
        let defaults = TenantQuotaLimits::default();
        let limits = TenantQuotaLimits {
            max_starts_per_minute: Some(100),
            ..TenantQuotaLimits::default()
        };
        store
            .configure_tenant_quota(&context, ORGANIZATION, 0, &limits)
            .await
            .expect("configure quota");
        for index in 0..20 {
            let reference = execution(index);
            store
                .admit_tenant_execution(&context, ORGANIZATION, &reference, &defaults, at(100))
                .await
                .expect("admission");
            store
                .release_tenant_execution(&context, ORGANIZATION, &reference, true, at(101))
                .await
                .expect("release");
        }

        // Act
        store
            .remove_tenant_quota_and_usage(&context, ORGANIZATION)
            .await
            .expect("offboarding");
        let remaining = state
            .list_keys(
                &context,
                &StateBackedFlowControlStore::tenant_state_scope(ORGANIZATION),
                None,
                100,
            )
            .await
            .expect("remaining keys");

        // Assert
        assert!(remaining.keys.is_empty());
        assert_eq!(running(&store, at(101)).await, 0);
    }
}
