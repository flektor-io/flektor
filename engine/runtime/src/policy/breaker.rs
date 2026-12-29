use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    #[default]
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Decision {
    Allow,
    Probe,
    Reject,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Policy {
    pub failure_threshold: u32,
    pub cooldown_seconds: i64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            cooldown_seconds: 30,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Breaker {
    pub state: State,
    pub consecutive_failures: u32,
    pub opened_at: Option<DateTime<Utc>>,
    pub probe_in_flight: bool,
}

impl Breaker {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "Published breaker API signature is deferred to CQ-1 WP5"
    )]
    pub fn before_call(&mut self, now: DateTime<Utc>, policy: Policy) -> Decision {
        match self.state {
            State::Closed => Decision::Allow,
            State::Open => {
                let ready = self.opened_at.is_some_and(|opened| {
                    now >= opened + Duration::seconds(policy.cooldown_seconds.max(0))
                });
                if ready && !self.probe_in_flight {
                    self.state = State::HalfOpen;
                    self.probe_in_flight = true;
                    Decision::Probe
                } else {
                    Decision::Reject
                }
            }
            State::HalfOpen => {
                if self.probe_in_flight {
                    Decision::Reject
                } else {
                    self.probe_in_flight = true;
                    Decision::Probe
                }
            }
        }
    }

    pub fn record_success(&mut self) {
        self.state = State::Closed;
        self.consecutive_failures = 0;
        self.opened_at = None;
        self.probe_in_flight = false;
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Published breaker API signature is deferred to CQ-1 WP5"
    )]
    pub fn record_failure(&mut self, now: DateTime<Utc>, policy: Policy) {
        self.probe_in_flight = false;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        if self.state == State::HalfOpen
            || self.consecutive_failures >= policy.failure_threshold.max(1)
        {
            self.state = State::Open;
            self.opened_at = Some(now);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BulkheadDecision {
    Admit,
    Reject,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Bulkhead {
    pub in_flight: i64,
}

impl Bulkhead {
    pub fn try_acquire(&mut self, limit: i64) -> BulkheadDecision {
        if limit <= 0 {
            return BulkheadDecision::Admit;
        }
        if self.in_flight >= limit {
            return BulkheadDecision::Reject;
        }
        self.in_flight += 1;
        BulkheadDecision::Admit
    }

    pub fn release(&mut self) {
        self.in_flight = (self.in_flight - 1).max(0);
    }
}

#[cfg(test)]
mod tests {
    use crate::policy::breaker::{
        Breaker, Bulkhead, BulkheadDecision, Decision, Duration, Policy, State, Utc,
    };

    #[test]
    fn bulkhead_admits_until_limit_and_releases() {
        let mut bulkhead = Bulkhead::default();
        assert_eq!(bulkhead.try_acquire(2), BulkheadDecision::Admit);
        assert_eq!(bulkhead.try_acquire(2), BulkheadDecision::Admit);
        assert_eq!(bulkhead.try_acquire(2), BulkheadDecision::Reject);
        bulkhead.release();
        assert_eq!(bulkhead.try_acquire(2), BulkheadDecision::Admit);
        assert_eq!(bulkhead.try_acquire(0), BulkheadDecision::Admit);
        bulkhead.release();
        bulkhead.release();
        bulkhead.release();
        assert_eq!(bulkhead.in_flight, 0);
    }

    #[test]
    fn breaker_covers_closed_open_and_half_open_decisions() {
        let now = Utc::now();
        let policy = Policy {
            failure_threshold: 2,
            cooldown_seconds: 10,
        };
        let mut breaker = Breaker::default();
        assert_eq!(breaker.before_call(now, policy.clone()), Decision::Allow);
        breaker.record_failure(now, policy.clone());
        assert_eq!(breaker.state, State::Closed);
        breaker.record_failure(now, policy.clone());
        assert_eq!(breaker.state, State::Open);
        assert_eq!(breaker.before_call(now, policy.clone()), Decision::Reject);
        assert_eq!(
            breaker.before_call(now + Duration::seconds(10), policy.clone()),
            Decision::Probe
        );
        assert_eq!(
            breaker.before_call(now + Duration::seconds(10), policy.clone()),
            Decision::Reject
        );
        breaker.record_failure(now + Duration::seconds(10), policy.clone());
        assert_eq!(breaker.state, State::Open);
        assert_eq!(
            breaker.before_call(now + Duration::seconds(20), policy),
            Decision::Probe
        );
        breaker.record_success();
        assert_eq!(breaker.state, State::Closed);
        assert_eq!(breaker.consecutive_failures, 0);
    }

    #[test]
    fn half_open_without_a_probe_allows_one_probe_and_zero_threshold_opens() {
        let now = Utc::now();
        let mut breaker = Breaker {
            state: State::HalfOpen,
            ..Breaker::default()
        };
        assert_eq!(breaker.before_call(now, Policy::default()), Decision::Probe);
        assert_eq!(
            breaker.before_call(now, Policy::default()),
            Decision::Reject
        );
        breaker.record_failure(
            now,
            Policy {
                failure_threshold: 0,
                cooldown_seconds: 0,
            },
        );
        assert_eq!(breaker.state, State::Open);
    }
}
