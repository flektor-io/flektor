use std::sync::atomic::AtomicU64 as SyncAtomicAtomicU64;
pub(super) static NEXT_BUILDER: SyncAtomicAtomicU64 = SyncAtomicAtomicU64::new(1);

pub(super) fn last_segment(operation: &str) -> &str {
    operation.rsplit('.').next().unwrap_or(operation)
}
