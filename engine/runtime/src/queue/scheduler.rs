use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::error::CoreError;
use crate::queue::VQueueId;
use crate::telemetry::Metrics;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchedulerPolicy {
    pub quantum: u32,
    pub weights: BTreeMap<String, u32>,
    pub reserved_slots: u32,
    #[serde(with = "duration_millis")]
    pub starvation_threshold: Duration,
    pub max_queues_per_round: usize,
}

impl Default for SchedulerPolicy {
    fn default() -> Self {
        Self {
            quantum: 8,
            weights: BTreeMap::new(),
            reserved_slots: 1,
            starvation_threshold: Duration::from_secs(60),
            max_queues_per_round: 64,
        }
    }
}

impl SchedulerPolicy {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.quantum == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "scheduler quantum must be positive".into(),
            });
        }
        if self.max_queues_per_round == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "scheduler max_queues_per_round must be positive".into(),
            });
        }
        if self.weights.values().any(|weight| *weight == 0) {
            return Err(CoreError::InvalidCommand {
                reason: "scheduler weights must be positive".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VQueueSnapshot {
    pub queue: VQueueId,
    pub depth: u64,
    pub suspended: u64,
    pub oldest_enqueued_at: Option<DateTime<Utc>>,
    pub ready: bool,
    pub blocked: bool,
}

impl VQueueSnapshot {
    pub fn eligible(&self, now: DateTime<Utc>) -> bool {
        let _ = now;
        self.depth > 0 && self.ready && !self.blocked
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SelectionReason {
    Deficit,
    Reserved,
    Starvation,
    OnlyQueue,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchedulingDecision {
    pub queue: VQueueId,
    pub take: usize,
    pub reason: SelectionReason,
}

pub struct FairScheduler {
    policy: SchedulerPolicy,
    deficits: BTreeMap<VQueueId, i64>,
}

struct AllocationPlan {
    allocations: BTreeMap<VQueueId, (usize, SelectionReason)>,
    remaining: usize,
    budget: usize,
}

impl FairScheduler {
    pub fn new(policy: SchedulerPolicy) -> Result<Self, CoreError> {
        policy.validate()?;
        Ok(Self {
            policy,
            deficits: BTreeMap::new(),
        })
    }

    pub fn policy(&self) -> &SchedulerPolicy {
        &self.policy
    }

    pub fn deficits(&self) -> &BTreeMap<VQueueId, i64> {
        &self.deficits
    }

    pub fn plan(
        &mut self,
        snapshots: &[VQueueSnapshot],
        budget: usize,
        now: DateTime<Utc>,
    ) -> Vec<SchedulingDecision> {
        if budget == 0 {
            return Vec::new();
        }
        let eligible = self.collect_eligible(snapshots, now);
        if eligible.is_empty() {
            return Vec::new();
        }
        let credits = self.assign_credits(&eligible);
        let starved = self.starved_queues(&eligible, now);
        let mut plan = AllocationPlan {
            allocations: BTreeMap::new(),
            remaining: budget,
            budget,
        };
        self.allocate_starvation(&starved, &mut plan);
        self.allocate_reserved(&eligible, &mut plan);
        self.allocate_deficit(&eligible, &mut plan);
        self.allocate_proportional(&eligible, &credits, &mut plan);
        let decisions = self.build_decisions(eligible, plan);
        for decision in &decisions {
            Metrics::scheduler_selection(match decision.reason {
                SelectionReason::Deficit => "deficit",
                SelectionReason::Reserved => "reserved",
                SelectionReason::Starvation => "starvation",
                SelectionReason::OnlyQueue => "only_queue",
            });
        }
        decisions
    }

    fn collect_eligible<'a>(
        &self,
        snapshots: &'a [VQueueSnapshot],
        now: DateTime<Utc>,
    ) -> Vec<&'a VQueueSnapshot> {
        let mut eligible: Vec<&VQueueSnapshot> = snapshots
            .iter()
            .filter(|snapshot| snapshot.eligible(now))
            .collect();
        eligible.sort_by(|left, right| left.queue.cmp(&right.queue));
        eligible.truncate(self.policy.max_queues_per_round);
        eligible
    }

    fn assign_credits(&mut self, eligible: &[&VQueueSnapshot]) -> BTreeMap<VQueueId, i64> {
        let active_ids: HashSet<VQueueId> = eligible
            .iter()
            .map(|snapshot| snapshot.queue.clone())
            .collect();
        self.deficits.retain(|queue, _| active_ids.contains(queue));
        let mut credits = BTreeMap::new();
        for snapshot in eligible {
            let weight = self.weight_for(snapshot);
            let quantum = i64::from(self.policy.quantum) * i64::from(weight);
            let cap = quantum.saturating_mul(2);
            let credit =
                (self.deficits.get(&snapshot.queue).copied().unwrap_or(0) + quantum).min(cap);
            self.deficits.insert(snapshot.queue.clone(), credit);
            credits.insert(snapshot.queue.clone(), credit);
        }
        credits
    }

    fn starved_queues<'a>(
        &self,
        eligible: &[&'a VQueueSnapshot],
        now: DateTime<Utc>,
    ) -> Vec<&'a VQueueSnapshot> {
        let starvation_age = chrono::Duration::from_std(self.policy.starvation_threshold)
            .unwrap_or_else(|_| chrono::Duration::zero());
        eligible
            .iter()
            .copied()
            .filter(|snapshot| {
                snapshot
                    .oldest_enqueued_at
                    .is_some_and(|oldest| now - oldest >= starvation_age)
            })
            .collect()
    }

    fn allocate_starvation(&self, starved: &[&VQueueSnapshot], plan: &mut AllocationPlan) {
        for snapshot in starved {
            if plan.remaining == 0 {
                break;
            }
            let take = 1.min(snapshot.depth as usize);
            plan.allocations
                .insert(snapshot.queue.clone(), (take, SelectionReason::Starvation));
            plan.remaining -= take;
        }
    }

    fn allocate_reserved(&self, eligible: &[&VQueueSnapshot], plan: &mut AllocationPlan) {
        if plan.remaining == 0 || self.policy.reserved_slots == 0 {
            return;
        }
        for snapshot in eligible {
            if plan.remaining == 0
                || plan.allocations.contains_key(&snapshot.queue)
                || self.deficits[&snapshot.queue] >= i64::from(self.policy.quantum)
            {
                continue;
            }
            let take = 1.min(snapshot.depth as usize);
            plan.allocations
                .insert(snapshot.queue.clone(), (take, SelectionReason::Reserved));
            plan.remaining -= take;
            if plan.allocations.len() >= self.policy.reserved_slots as usize {
                break;
            }
        }
    }

    fn allocate_deficit(&self, eligible: &[&VQueueSnapshot], plan: &mut AllocationPlan) {
        if plan.remaining == 0 {
            return;
        }
        for snapshot in eligible {
            if plan.remaining == 0 {
                break;
            }
            if plan.allocations.contains_key(&snapshot.queue) {
                continue;
            }
            let take = 1.min(snapshot.depth as usize);
            if take > 0 {
                let reason = if eligible.len() == 1 {
                    SelectionReason::OnlyQueue
                } else {
                    SelectionReason::Deficit
                };
                plan.allocations
                    .insert(snapshot.queue.clone(), (take, reason));
                plan.remaining -= take;
            }
        }
    }

    fn allocate_proportional(
        &self,
        eligible: &[&VQueueSnapshot],
        credits: &BTreeMap<VQueueId, i64>,
        plan: &mut AllocationPlan,
    ) {
        if plan.remaining == 0 {
            return;
        }
        let total_credit: i64 = credits.values().sum::<i64>().max(1);
        let mut remainders = Vec::new();
        for snapshot in eligible {
            if plan.remaining == 0 {
                break;
            }
            let already = plan
                .allocations
                .get(&snapshot.queue)
                .map_or(0, |(take, _)| *take);
            let available = (snapshot.depth as usize).saturating_sub(already);
            if available == 0 {
                continue;
            }
            let target = ((plan.budget as i64 * credits[&snapshot.queue]) / total_credit) as usize;
            let take = target.saturating_sub(already).min(available);
            if take > 0 {
                plan.allocations
                    .entry(snapshot.queue.clone())
                    .and_modify(|entry| entry.0 += take)
                    .or_insert((take, SelectionReason::Deficit));
                plan.remaining -= take;
            }
            remainders.push((snapshot.queue.clone(), available.saturating_sub(take)));
        }
        for (queue, available) in remainders {
            if plan.remaining == 0 {
                break;
            }
            if available > 0 {
                plan.allocations
                    .entry(queue)
                    .and_modify(|entry| entry.0 += 1)
                    .or_insert((1, SelectionReason::Deficit));
                plan.remaining -= 1;
            }
        }
    }

    fn build_decisions(
        &mut self,
        eligible: Vec<&VQueueSnapshot>,
        plan: AllocationPlan,
    ) -> Vec<SchedulingDecision> {
        let mut decisions = Vec::new();
        for snapshot in eligible {
            if let Some((take, reason)) = plan.allocations.get(&snapshot.queue).copied() {
                let take = take.min(snapshot.depth as usize);
                if take > 0 {
                    *self.deficits.entry(snapshot.queue.clone()).or_default() -= take as i64;
                    decisions.push(SchedulingDecision {
                        queue: snapshot.queue.clone(),
                        take,
                        reason,
                    });
                }
            }
        }
        decisions
    }

    fn weight_for(&self, snapshot: &VQueueSnapshot) -> u32 {
        let mut best = (0usize, 1u32);
        for (pattern, weight) in &self.policy.weights {
            if glob_matches(pattern, snapshot.queue.as_str()) {
                let specificity = pattern.bytes().filter(|byte| *byte != b'*').count();
                if specificity >= best.0 {
                    best = (specificity, *weight);
                }
            }
        }
        if best.0 == 0 && snapshot.suspended > 0 {
            2
        } else {
            best.1
        }
    }
}

fn glob_matches(pattern: &str, value: &str) -> bool {
    let pattern = pattern.as_bytes();
    let value = value.as_bytes();
    let mut pi = 0;
    let mut vi = 0;
    let mut star = None;
    let mut star_value = 0;
    while vi < value.len() {
        if pi < pattern.len() && (pattern[pi] == value[vi] || pattern[pi] == b'*') {
            if pattern[pi] == b'*' {
                star = Some(pi);
                star_value = vi;
                pi += 1;
            } else {
                pi += 1;
                vi += 1;
            }
        } else if let Some(star_index) = star {
            pi = star_index + 1;
            star_value += 1;
            vi = star_value;
        } else {
            return false;
        }
    }
    while pi < pattern.len() && pattern[pi] == b'*' {
        pi += 1;
    }
    pi == pattern.len()
}

mod duration_millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_millis().min(u128::from(u64::MAX)) as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Duration::from_millis(u64::deserialize(deserializer)?))
    }
}

#[cfg(test)]
mod tests {
    use crate::queue::scheduler::{
        Duration, FairScheduler, SchedulerPolicy, SelectionReason, Utc, VQueueId, VQueueSnapshot,
        glob_matches,
    };

    fn snapshot(name: &str, depth: u64) -> VQueueSnapshot {
        VQueueSnapshot {
            queue: VQueueId::new(name).expect("queue id"),
            depth,
            suspended: 0,
            oldest_enqueued_at: None,
            ready: true,
            blocked: false,
        }
    }

    #[test]
    fn scheduler_policy_rejects_zero_limits_and_weights() {
        // Arrange
        let zero_quantum = SchedulerPolicy {
            quantum: 0,
            ..SchedulerPolicy::default()
        };
        let zero_round = SchedulerPolicy {
            max_queues_per_round: 0,
            ..SchedulerPolicy::default()
        };
        let mut zero_weight = SchedulerPolicy::default();
        zero_weight.weights.insert("queue".into(), 0);

        // Act
        let quantum_error = zero_quantum.validate();
        let round_error = zero_round.validate();
        let weight_error = zero_weight.validate();

        // Assert
        assert!(quantum_error.is_err());
        assert!(round_error.is_err());
        assert!(weight_error.is_err());
    }

    #[test]
    fn scheduler_plan_handles_empty_ineligible_and_single_queue_inputs() {
        // Arrange
        let mut scheduler = FairScheduler::new(SchedulerPolicy::default()).expect("scheduler");
        let mut blocked = snapshot("blocked", 2);
        blocked.blocked = true;
        let ready = snapshot("ready", 3);

        // Act
        let empty = scheduler.plan(&[], 1, Utc::now());
        let blocked_plan = scheduler.plan(&[blocked], 1, Utc::now());
        let single = scheduler.plan(&[ready], 2, Utc::now());

        // Assert
        assert!(empty.is_empty());
        assert!(blocked_plan.is_empty());
        assert_eq!(single.len(), 1);
        assert_eq!(single[0].take, 2);
        assert_eq!(single[0].reason, SelectionReason::OnlyQueue);
    }

    #[test]
    fn scheduler_prioritizes_starved_queues_and_applies_specific_weights() {
        // Arrange
        let now = Utc::now();
        let mut policy = SchedulerPolicy {
            starvation_threshold: Duration::from_secs(1),
            ..SchedulerPolicy::default()
        };
        policy.weights.insert("interactive-*".into(), 4);
        let mut scheduler = FairScheduler::new(policy).expect("scheduler");
        let mut starved = snapshot("interactive-old", 2);
        starved.oldest_enqueued_at = Some(now - chrono::Duration::seconds(2));
        let weighted = snapshot("interactive-new", 4);

        // Act
        let decisions = scheduler.plan(&[weighted, starved], 2, now);

        // Assert
        let old = decisions
            .iter()
            .find(|decision| decision.queue.as_str() == "interactive-old")
            .expect("starved decision");
        assert_eq!(old.reason, SelectionReason::Starvation);
        assert_eq!(old.take, 1);
        assert!(
            scheduler
                .deficits()
                .contains_key(&VQueueId::new("interactive-new").unwrap())
        );
    }

    #[test]
    fn scheduler_glob_matching_supports_exact_prefix_and_suffix_patterns() {
        // Arrange
        let patterns = [
            ("queue-*", "queue-a", true),
            ("*-a", "queue-a", true),
            ("queue-a", "queue-a", true),
            ("queue-b", "queue-a", false),
        ];

        // Act
        let results = patterns
            .iter()
            .map(|(pattern, value, _)| glob_matches(pattern, value))
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            results,
            patterns
                .iter()
                .map(|(_, _, expected)| *expected)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn scheduler_exercises_reserved_proportional_and_deficit_allocations() {
        let now = Utc::now();
        let mut policy = SchedulerPolicy {
            quantum: 2,
            reserved_slots: 1,
            max_queues_per_round: 1,
            ..SchedulerPolicy::default()
        };
        policy.weights.insert("fast".into(), 3);
        let mut scheduler = FairScheduler::new(policy).unwrap();
        let mut fast = snapshot("fast", 8);
        fast.suspended = 1;
        let slow = snapshot("slow", 8);

        // Arrange
        let zero = scheduler.plan(&[fast.clone()], 0, now);
        let first = scheduler.plan(&[fast.clone(), slow.clone()], 5, now);
        let second = scheduler.plan(&[fast.clone(), slow.clone()], 1, now);

        // Act
        let truncated = scheduler.plan(&[fast.clone(), slow.clone()], 2, now);
        let ineligible = scheduler.plan(
            &[VQueueSnapshot {
                depth: 1,
                ready: false,
                ..snapshot("not-ready", 1)
            }],
            1,
            now,
        );

        // Assert
        assert!(zero.is_empty());
        assert!(!first.is_empty());
        assert!(!second.is_empty());
        assert!(truncated.len() <= 1);
        assert!(ineligible.is_empty());
        assert!(scheduler.deficits().len() <= 1);
    }

    #[test]
    fn scheduler_uses_reserved_slots_and_only_queue_fallbacks() {
        let now = Utc::now();
        let mut policy = SchedulerPolicy {
            quantum: 1,
            reserved_slots: 2,
            ..SchedulerPolicy::default()
        };
        policy.weights.insert("*".into(), 9);
        let mut scheduler = FairScheduler::new(policy).unwrap();
        let one = snapshot("one", 1);
        let two = snapshot("two", 1);

        // Arrange
        let decisions = scheduler.plan(&[one, two], 3, now);

        // Act
        let only = scheduler.plan(&[snapshot("solo", 2)], 2, now);

        // Assert
        assert_eq!(decisions.len(), 2);
        assert!(decisions.iter().all(|d| d.take == 1));
        assert_eq!(only[0].reason, SelectionReason::OnlyQueue);
    }
}
