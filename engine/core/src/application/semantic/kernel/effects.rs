use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::semantic::kernel::implementation::EffectIntent;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum EffectDispatchError {
    #[error("effect dispatcher lock is poisoned")]
    LockPoisoned,
    #[error("effect dispatch failed: <redacted>")]
    Backend(String),
}

impl From<String> for EffectDispatchError {
    fn from(message: String) -> Self {
        Self::Backend(message)
    }
}

impl From<&str> for EffectDispatchError {
    fn from(message: &str) -> Self {
        Self::Backend(message.to_owned())
    }
}

pub trait EffectDispatcher: Send + Sync {
    fn dispatch(&self, effect: EffectIntent) -> Result<(), EffectDispatchError>;
}

#[derive(Default)]
pub struct InMemoryEffectDispatcher {
    pub(super) effects: Mutex<BTreeMap<String, EffectIntent>>,
}

impl InMemoryEffectDispatcher {
    pub fn effects(&self) -> Result<Vec<EffectIntent>, EffectDispatchError> {
        self.effects
            .lock()
            .map(|effects| effects.values().cloned().collect())
            .map_err(|_| EffectDispatchError::LockPoisoned)
    }
}

impl EffectDispatcher for InMemoryEffectDispatcher {
    fn dispatch(&self, effect: EffectIntent) -> Result<(), EffectDispatchError> {
        self.effects
            .lock()
            .map_err(|_| EffectDispatchError::LockPoisoned)?
            .entry(effect.id().to_owned())
            .or_insert(effect);
        Ok(())
    }
}
