use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use rand::RngExt;

use crate::contracts::ports::IdGenerator;
use crate::domain::context::Clock;

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> chrono::DateTime<Utc> {
        Utc::now()
    }
}

#[derive(Default)]
pub struct TestIdGen {
    counter: AtomicU64,
}

impl IdGenerator for TestIdGen {
    fn new_id(&self) -> String {
        let nanos = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let counter = self.counter.fetch_add(1, Ordering::Relaxed) + 1;
        let entropy: u128 = rand::rng().random();
        format!("local-{nanos}-{counter}-{entropy:032x}")
    }
}
