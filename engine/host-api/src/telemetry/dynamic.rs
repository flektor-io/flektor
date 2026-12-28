//! Process-wide descriptors shared with metrics recorders.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock, PoisonError};

use crate::telemetry::{MetricCatalog, MetricKind};

/// Shape of a workflow-owned metric, shared by all definitions using its name.
#[derive(Clone, Debug, PartialEq)]
pub struct DynamicMetricDescriptor {
    /// Full exported name.
    pub name: String,
    /// Recording kind.
    pub kind: MetricKind,
    /// Exported unit.
    pub unit: String,
    /// Sorted label keys.
    pub labels: Vec<String>,
    /// Optional histogram boundaries.
    pub buckets: Option<Vec<f64>>,
}

type Entries = BTreeMap<String, (DynamicMetricDescriptor, usize)>;

fn entries() -> &'static Mutex<Entries> {
    static ENTRIES: OnceLock<Mutex<Entries>> = OnceLock::new();
    ENTRIES.get_or_init(Mutex::default)
}

/// Keeps a set of descriptors registered while a definition is admitted or cached.
#[derive(Debug)]
pub struct DynamicMetricRegistration {
    names: Vec<String>,
}

impl DynamicMetricRegistration {
    /// Registers all descriptors atomically, rejecting static names and conflicting shapes.
    pub fn register(descriptors: &[DynamicMetricDescriptor]) -> Result<Self, &'static str> {
        let mut unique = BTreeMap::new();
        for descriptor in descriptors {
            if MetricCatalog::get(&descriptor.name).is_some()
                || unique
                    .insert(descriptor.name.clone(), descriptor)
                    .is_some_and(|previous| previous != descriptor)
            {
                return Err("METRICS_DESCRIPTOR_CONFLICT");
            }
        }
        let mut entries = entries().lock().unwrap_or_else(PoisonError::into_inner);
        if unique.iter().any(|(name, descriptor)| {
            entries
                .get(name)
                .is_some_and(|(existing, _)| existing != *descriptor)
        }) {
            return Err("METRICS_DESCRIPTOR_CONFLICT");
        }
        let mut names = Vec::with_capacity(unique.len());
        for (name, descriptor) in unique {
            entries
                .entry(name.clone())
                .and_modify(|(_, count)| *count += 1)
                .or_insert_with(|| (descriptor.clone(), 1));
            names.push(name);
        }
        Ok(Self { names })
    }

    /// Looks up a currently registered descriptor.
    pub fn get(name: &str) -> Option<DynamicMetricDescriptor> {
        entries()
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .map(|(descriptor, _)| descriptor.clone())
    }
}

impl Drop for DynamicMetricRegistration {
    fn drop(&mut self) {
        let mut entries = entries().lock().unwrap_or_else(PoisonError::into_inner);
        for name in &self.names {
            if let Some((_, count)) = entries.get_mut(name) {
                *count -= 1;
                if *count == 0 {
                    entries.remove(name);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::slice::from_ref;

    use super::{DynamicMetricDescriptor, DynamicMetricRegistration, MetricKind};

    #[test]
    fn registration_shares_shapes_and_releases_on_last_drop() {
        let descriptor = DynamicMetricDescriptor {
            name: "flektor_wf_registration_test".into(),
            kind: MetricKind::Counter,
            unit: "1".into(),
            labels: vec!["node".into()],
            buckets: None,
        };
        let first = DynamicMetricRegistration::register(from_ref(&descriptor)).unwrap();
        let second = DynamicMetricRegistration::register(from_ref(&descriptor)).unwrap();
        let mut conflict = descriptor.clone();
        conflict.unit = "s".into();
        assert!(DynamicMetricRegistration::register(&[conflict]).is_err());
        drop(first);
        assert!(DynamicMetricRegistration::get(&descriptor.name).is_some());
        drop(second);
        assert!(DynamicMetricRegistration::get(&descriptor.name).is_none());
    }
}
