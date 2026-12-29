//! Loom models for membership renewal, lease expiry, and commit fencing.

use loom::sync::{Arc, Mutex};
use loom::thread;

#[derive(Clone, Copy)]
struct Lease {
    epoch: u8,
    valid_until: u8,
    active: bool,
}

struct Authority {
    lease: Lease,
    committed: bool,
}

struct Cluster {
    authority: Mutex<Authority>,
}

impl Cluster {
    fn new() -> Self {
        Self {
            authority: Mutex::new(Authority {
                lease: Lease {
                    epoch: 1,
                    valid_until: 2,
                    active: true,
                },
                committed: false,
            }),
        }
    }

    fn renew(&self, epoch: u8) -> bool {
        let mut authority = self.authority.lock().expect("authority lock");
        if !authority.lease.active || authority.lease.epoch != epoch {
            return false;
        }
        authority.lease.valid_until = 4;
        true
    }

    fn reclaim(&self, now: u8) -> Option<u8> {
        let mut authority = self.authority.lock().expect("authority lock");
        if authority.lease.active && authority.lease.valid_until > now {
            return None;
        }
        authority.lease.epoch = authority.lease.epoch.saturating_add(1);
        authority.lease.valid_until = now.saturating_add(2);
        authority.lease.active = true;
        Some(authority.lease.epoch)
    }

    fn commit(&self, epoch: u8, now: u8) -> bool {
        let mut authority = self.authority.lock().expect("authority lock");
        let lease = authority.lease;
        if !lease.active || lease.epoch != epoch || lease.valid_until <= now || authority.committed
        {
            return false;
        }
        authority.committed = true;
        true
    }
}

#[test]
fn loom_membership_renewal_and_reclaim_keep_the_authority_epoch_monotonic() {
    loom::model(|| {
        // Arrange
        let cluster = Arc::new(Cluster::new());
        let renewing = Arc::clone(&cluster);
        let reclaiming = Arc::clone(&cluster);

        // Act
        let renewal = thread::spawn(move || renewing.renew(1));
        let reclaim = thread::spawn(move || reclaiming.reclaim(2));
        let renewed = renewal.join().expect("renewal thread");
        let reclaimed_epoch = reclaim.join().expect("reclaim thread");

        // Assert
        let authority = cluster.authority.lock().expect("authority lock");
        assert!(authority.lease.epoch == 1 || authority.lease.epoch == 2);
        if renewed {
            assert!(reclaimed_epoch.is_none() || authority.lease.epoch == 2);
        }
        if reclaimed_epoch.is_some() {
            assert_eq!(authority.lease.epoch, 2);
        }
    });
}

#[test]
fn loom_membership_commit_and_reclaim_never_commit_under_an_expired_or_old_epoch() {
    loom::model(|| {
        // Arrange
        let cluster = Arc::new(Cluster::new());
        let committing = Arc::clone(&cluster);
        let reclaiming = Arc::clone(&cluster);

        // Act
        let commit = thread::spawn(move || committing.commit(1, 2));
        let reclaim = thread::spawn(move || reclaiming.reclaim(2));
        let committed = commit.join().expect("commit thread");
        let reclaimed_epoch = reclaim.join().expect("reclaim thread");

        // Assert
        let authority = cluster.authority.lock().expect("authority lock");
        assert!(!committed);
        assert!(!authority.committed);
        assert_eq!(reclaimed_epoch, Some(2));
        assert_eq!(authority.lease.epoch, 2);
    });
}

#[test]
fn loom_two_hosts_can_commit_a_revision_only_once() {
    loom::model(|| {
        // Arrange
        let cluster = Arc::new(Cluster::new());
        let first = Arc::clone(&cluster);
        let second = Arc::clone(&cluster);

        // Act
        let first_commit = thread::spawn(move || first.commit(1, 1));
        let second_commit = thread::spawn(move || second.commit(1, 1));
        let first_committed = first_commit.join().expect("first commit thread");
        let second_committed = second_commit.join().expect("second commit thread");

        // Assert
        assert_ne!(first_committed, second_committed);
        assert!(cluster.authority.lock().expect("authority lock").committed);
    });
}
