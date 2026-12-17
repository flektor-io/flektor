use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::context::ExecutionContext;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecisionBudget {
    pub expires_at: DateTime<Utc>,
    #[serde(default)]
    pub reserve_ms: u32,
}

impl DecisionBudget {
    pub fn new(expires_at: DateTime<Utc>, reserve_ms: u32) -> Self {
        Self {
            expires_at,
            reserve_ms,
        }
    }

    pub fn from_execution(execution: &ExecutionContext) -> Option<Self> {
        execution
            .deadline_at
            .map(|expires_at| Self::new(expires_at, execution.budget_reserve_ms.unwrap_or(0)))
    }

    pub fn remaining(&self, now: DateTime<Utc>) -> Duration {
        let reserve = Duration::try_milliseconds(i64::from(self.reserve_ms))
            .unwrap_or_else(|| Duration::milliseconds(0));
        let remaining = self.expires_at - now - reserve;
        if remaining > Duration::zero() {
            remaining
        } else {
            Duration::zero()
        }
    }

    pub fn remaining_ms(&self, now: DateTime<Utc>) -> i64 {
        self.remaining(now).num_milliseconds().max(0)
    }

    pub fn is_exhausted(&self, now: DateTime<Utc>) -> bool {
        self.remaining(now).is_zero()
    }
}

#[cfg(test)]
mod tests {
    use crate::budget::{DateTime, DecisionBudget, Duration, ExecutionContext, Utc};
    use chrono::TimeZone;

    fn base() -> DateTime<Utc> {
        Utc.timestamp_opt(1_700_000_000, 0)
            .single()
            .expect("fixed instant")
    }

    fn budget(offset_ms: i64, reserve_ms: u32) -> DecisionBudget {
        DecisionBudget::new(base() + Duration::milliseconds(offset_ms), reserve_ms)
    }

    #[test]
    fn remaining_subtracts_the_reserve() {
        let budget = budget(180, 10);
        assert_eq!(budget.remaining_ms(base()), 170);
    }

    #[test]
    fn a_reserve_equal_to_the_window_exhausts_the_budget() {
        let budget = budget(10, 10);
        assert_eq!(budget.remaining_ms(base()), 0);
        assert!(budget.is_exhausted(base()));
    }

    #[test]
    fn remaining_saturates_at_zero_instead_of_going_negative() {
        let budget = budget(-5_000, 10);
        assert_eq!(budget.remaining(base()), Duration::zero());
        assert_eq!(budget.remaining_ms(base()), 0);
        assert!(budget.is_exhausted(base()));
    }

    #[test]
    fn a_budget_with_room_is_not_exhausted() {
        let budget = budget(800, 10);
        assert_eq!(budget.remaining_ms(base()), 790);
        assert!(!budget.is_exhausted(base()));
    }

    #[test]
    fn an_execution_without_deadline_has_no_budget() {
        let execution = ExecutionContext::default();
        assert!(DecisionBudget::from_execution(&execution).is_none());
    }

    #[test]
    fn an_execution_with_deadline_carries_the_configured_reserve() {
        let execution = ExecutionContext {
            deadline_at: Some(base() + Duration::milliseconds(180)),
            budget_reserve_ms: Some(25),
            ..ExecutionContext::default()
        };
        let budget = DecisionBudget::from_execution(&execution).expect("budget");
        assert_eq!(budget.reserve_ms, 25);
        assert_eq!(budget.remaining_ms(base()), 155);
    }

    #[test]
    fn a_deadline_without_configured_reserve_keeps_the_previous_behaviour() {
        let execution = ExecutionContext {
            deadline_at: Some(base() + Duration::milliseconds(180)),
            ..ExecutionContext::default()
        };
        let budget = DecisionBudget::from_execution(&execution).expect("budget");
        assert_eq!(budget.reserve_ms, 0);
        assert_eq!(budget.remaining_ms(base()), 180);
    }
}
