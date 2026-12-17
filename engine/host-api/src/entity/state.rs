use crate::domain::context::{EntityRef, ExecutionRef};
use crate::domain::error::CoreError;
use crate::domain::state::{FencingToken, StateEntry, StateKey};
use crate::domain::utils::Component;
use crate::domain::utils::JsonMap;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

use crate::entity::{EntityCommand, EntityCommandOutboxRecord};
pub const ENTITY_SCHEMA_VERSION: i32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityState {
    pub schema_version: i32,
    pub entity: EntityRef,
    pub state: JsonMap,
    #[serde(default, with = "crate::domain::state::state_entries_serde")]
    pub kv: BTreeMap<StateKey, StateEntry>,
    #[serde(default)]
    pub kv_revisions: BTreeMap<StateKey, i64>,
    #[serde(default)]
    pub inbox: BTreeMap<String, EntityCommand>,
    #[serde(default)]
    pub command_attempts: BTreeMap<String, u32>,
    #[serde(default)]
    pub next_command_seq: u64,
    #[serde(default)]
    pub command_outbox: BTreeMap<String, EntityCommandOutboxRecord>,
    pub revision: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub lock: Option<EntityLock>,
}

impl EntityState {
    pub fn is_pristine(&self) -> bool {
        self.revision == 0
            && self.state.is_empty()
            && self.kv.is_empty()
            && self.inbox.is_empty()
            && self.command_outbox.is_empty()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityLock {
    pub holder: LockHolder,
    pub fencing_token: FencingToken,
    pub generation: i64,
    pub acquired_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl EntityLock {
    pub fn is_live(&self, now: DateTime<Utc>) -> bool {
        self.expires_at > now
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LockHolder {
    Invocation {
        execution: ExecutionRef,
        invocation_id: String,
    },
    StateMutation {
        mutation_id: String,
    },
}

impl LockHolder {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Invocation {
                execution,
                invocation_id,
            } => {
                execution.validate()?;
                Component::validate_bounded(invocation_id, "entity invocation_id", 256)
            }
            Self::StateMutation { mutation_id } => {
                Component::validate_bounded(mutation_id, "entity mutation_id", 256)
            }
        }
    }
    pub fn can_reacquire(&self, incoming: &Self) -> bool {
        match (self, incoming) {
            (
                Self::Invocation {
                    invocation_id: held,
                    ..
                },
                Self::Invocation {
                    invocation_id: next,
                    ..
                },
            ) => held == next,
            (
                Self::StateMutation { mutation_id: held },
                Self::StateMutation { mutation_id: next },
            ) => held == next,
            _ => false,
        }
    }
    pub fn describe(&self) -> String {
        match self {
            Self::Invocation {
                execution,
                invocation_id,
            } => format!("invocation:{}/{}", execution.canonical(), invocation_id),
            Self::StateMutation { mutation_id } => format!("stateMutation:{mutation_id}"),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityLockRequest {
    pub entity: EntityRef,
    pub holder: LockHolder,
    pub now: DateTime<Utc>,
    pub lease: Duration,
    pub fencing_token: Option<FencingToken>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityLockRenewal {
    pub entity: EntityRef,
    pub holder: LockHolder,
    pub fencing_token: FencingToken,
    pub now: DateTime<Utc>,
    pub lease: Duration,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityMutation {
    pub entity: EntityRef,
    pub expected_revision: i64,
    pub fencing_token: FencingToken,
    pub state: JsonMap,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityCommit {
    pub revision: i64,
    pub state: JsonMap,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntityError {
    Locked { holder: String },
    Conflict,
}

impl EntityError {
    pub fn locked(holder: impl Into<String>) -> Self {
        Self::Locked {
            holder: holder.into(),
        }
    }
}

impl From<EntityError> for CoreError {
    fn from(error: EntityError) -> Self {
        match error {
            EntityError::Locked { holder } => CoreError::EntityLocked { holder },
            EntityError::Conflict => CoreError::EntityConflict,
        }
    }
}
