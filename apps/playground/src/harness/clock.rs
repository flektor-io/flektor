use std::sync::Arc;

use chrono::{DateTime, Utc};

pub use flektor_runtime::local::volatile::VolatileClock;

pub fn fixed_clock() -> Arc<VolatileClock> {
    Arc::new(VolatileClock::default())
}

#[expect(
    clippy::expect_used,
    reason = "The playground clock formats a fixed valid timestamp supplied by its deterministic test clock."
)]
pub fn normalized_timestamp() -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(1_700_000_000, 0).expect("fixed timestamp")
}
