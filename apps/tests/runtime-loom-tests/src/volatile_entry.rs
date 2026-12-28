//! Loom model of the volatile execution entry and its purge race.

use loom::sync::{Arc, Mutex};
use loom::thread;

struct Entry {
    value: Option<u8>,
    removed: bool,
}

struct EntryMap {
    shard: Mutex<Option<Arc<Mutex<Entry>>>>,
}

impl EntryMap {
    fn new() -> Self {
        Self {
            shard: Mutex::new(None),
        }
    }

    fn entry(&self, create: bool) -> Option<Arc<Mutex<Entry>>> {
        let mut shard = self.shard.lock().expect("entry shard lock");
        if create {
            Some(Arc::clone(shard.get_or_insert_with(|| {
                Arc::new(Mutex::new(Entry {
                    value: None,
                    removed: false,
                }))
            })))
        } else {
            shard.clone()
        }
    }

    fn with_entry<T>(&self, create: bool, operation: impl FnOnce(&mut Entry) -> T) -> Option<T> {
        let mut operation = Some(operation);
        loop {
            let entry = self.entry(create)?;
            let mut entry = entry.lock().expect("execution entry lock");
            if entry.removed {
                if create {
                    continue;
                }
                return None;
            }
            return Some(operation.take().expect("entry operation")(&mut entry));
        }
    }

    fn remove(&self) -> Option<Option<u8>> {
        let mut shard = self.shard.lock().expect("entry shard lock");
        let entry = shard.as_ref()?.clone();
        let mut entry = entry.lock().expect("execution entry lock");
        entry.removed = true;
        let value = entry.value.take();
        *shard = None;
        Some(value)
    }
}

#[test]
fn loom_execution_entry_commit_and_purge_race_keeps_only_a_live_entry() {
    loom::model(|| {
        let entries = Arc::new(EntryMap::new());
        entries
            .with_entry(true, |entry| entry.value = Some(1))
            .expect("initial entry");
        let committing_entries = Arc::clone(&entries);
        let purging_entries = Arc::clone(&entries);
        let retrying_entries = Arc::clone(&entries);

        let commit = thread::spawn(move || {
            committing_entries
                .with_entry(true, |entry| {
                    entry.value = Some(entry.value.unwrap_or_default().saturating_add(1));
                })
                .expect("commit entry");
        });
        let purge = thread::spawn(move || {
            purging_entries.remove();
        });
        let retry = thread::spawn(move || {
            retrying_entries
                .with_entry(true, |entry| {
                    assert!(!entry.removed);
                    entry.value.get_or_insert(3);
                })
                .expect("retried entry");
        });

        commit.join().expect("commit thread");
        purge.join().expect("purge thread");
        retry.join().expect("retry thread");

        if let Some((removed, value)) =
            entries.with_entry(false, |entry| (entry.removed, entry.value))
        {
            assert!(!removed);
            assert!(value.is_some());
        }
    });
}
