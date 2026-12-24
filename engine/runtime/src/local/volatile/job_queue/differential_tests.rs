//! Differential tests: the due-time index must select, order, and report exactly like the
//! pre-index algorithm on random schedules.

use super::legacy_reference::LegacyQueueState;
use super::*;

const BASE_SECONDS: i64 = 1_700_000_000;
const EXECUTIONS: usize = 6;
const WAITS_MS: [i64; 4] = [0, 500, 2_000, 3_600_000];

struct Schedule(u64);

impl Schedule {
    fn next(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

struct Models {
    indexed: QueueState,
    legacy: LegacyQueueState,
    due: BTreeMap<String, DateTime<Utc>>,
    now: DateTime<Utc>,
    created: usize,
}

impl Models {
    fn new() -> Self {
        Self {
            indexed: QueueState::default(),
            legacy: LegacyQueueState::default(),
            due: BTreeMap::new(),
            now: Utc
                .timestamp_opt(BASE_SECONDS, 0)
                .single()
                .expect("fixed base time"),
            created: 0,
        }
    }

    fn job(&mut self, execution: usize, publish_event: bool) -> Job {
        self.created += 1;
        let name = format!("job-{}", self.created);
        Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new(format!("execution-{execution}"), "run-0")
                .expect("execution"),
            invocation_id: InvocationId::new(format!("inv-{name}")).expect("invocation id"),
            namespace: "tenant".into(),
            environment: "test".into(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(format!("transition-{name}")).expect("transition id"),
            node: JobNodeRef::named(&name).expect("node id"),
            kind: if publish_event {
                JobKind::PublishEvent
            } else {
                JobKind::Run
            },
        }
    }

    fn push(&mut self, schedule: &mut Schedule) {
        let execution = schedule.next(EXECUTIONS as u64) as usize;
        let publish_event = schedule.next(10) == 0;
        let due_at = (schedule.next(100) < 45)
            .then(|| self.now + ChronoDuration::milliseconds(schedule.next(6_000) as i64 + 1));
        let payload_bytes = schedule.next(512) as usize;
        let job = self.job(execution, publish_event);
        if let Some(due_at) = due_at {
            self.due.insert(job.transition_id.to_string(), due_at);
        }
        self.legacy
            .push(job.clone(), payload_bytes, self.now, due_at);
        self.indexed.push(job, payload_bytes, self.now, due_at);
    }

    fn receive(&mut self, schedule: &mut Schedule) {
        let limit = schedule.next(6) as usize + 1;
        let wait = Duration::from_millis(WAITS_MS[schedule.next(4) as usize] as u64);
        let legacy = self.legacy.select_due(limit, self.now, wait, &self.due);
        let indexed = self.indexed.select_due(limit, self.now, wait);
        for queued in &legacy.selected {
            self.due.remove(queued.job.transition_id.as_ref());
        }
        let legacy_ids: Vec<_> = legacy
            .selected
            .iter()
            .map(|queued| queued.job.transition_id.to_string())
            .collect();
        let indexed_ids: Vec<_> = indexed
            .selected
            .iter()
            .map(|queued| queued.job.transition_id.to_string())
            .collect();
        assert_eq!(indexed_ids, legacy_ids);
    }

    fn remove_execution(&mut self, schedule: &mut Schedule) {
        let execution = ExecutionRef::new(
            format!("execution-{}", schedule.next(EXECUTIONS as u64)),
            "run-0",
        )
        .expect("execution");
        let (removed_ids, legacy_bytes) = self.legacy.remove_execution(&execution);
        for id in removed_ids {
            self.due.remove(&id);
        }
        assert_eq!(self.indexed.remove_execution(&execution), legacy_bytes);
    }

    fn assert_same_state(&self) {
        assert_eq!(self.indexed.len(), self.legacy.len());
        assert_eq!(
            self.indexed.earliest_due_at(),
            self.due.values().copied().min()
        );
        assert_eq!(self.indexed.scheduled_len(), self.due.len());
        let indexed: Vec<_> = self
            .indexed
            .iter()
            .map(|job| job.transition_id.to_string())
            .collect();
        let legacy: Vec<_> = self
            .legacy
            .iter()
            .map(|job| job.transition_id.to_string())
            .collect();
        assert_eq!(indexed, legacy);
    }
}

#[test]
fn indexed_selection_matches_the_pre_index_algorithm_on_random_schedules() {
    for seed in 1..=600u64 {
        // Arrange
        let mut schedule = Schedule(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut models = Models::new();

        for _ in 0..240 {
            // Act
            match schedule.next(10) {
                0..=4 => models.push(&mut schedule),
                5..=8 => models.receive(&mut schedule),
                _ => models.remove_execution(&mut schedule),
            }
            models.now += ChronoDuration::milliseconds(schedule.next(1_500) as i64);

            // Assert
            models.assert_same_state();
        }
    }
}

#[test]
fn bounded_due_selection_matches_reference_for_small_and_large_batches() {
    for limit in [1, 8, 64, 200, FULL_SORT_LIMIT] {
        for shared_execution in [false, true] {
            let mut models = Models::new();
            let due_at = models.now + ChronoDuration::milliseconds(500);
            for index in 0..180 {
                let execution = if shared_execution { 0 } else { index };
                let job = models.job(execution, false);
                models.due.insert(job.transition_id.to_string(), due_at);
                models.legacy.push(job.clone(), 0, models.now, Some(due_at));
                models.indexed.push(job, 0, models.now, Some(due_at));
            }
            models.now += ChronoDuration::seconds(1);

            let legacy =
                models
                    .legacy
                    .select_due(limit, models.now, Duration::from_secs(1), &models.due);
            let indexed = models
                .indexed
                .select_due(limit, models.now, Duration::from_secs(1));
            let legacy_ids = legacy
                .selected
                .iter()
                .map(|queued| queued.job.transition_id.to_string())
                .collect::<Vec<_>>();
            let indexed_ids = indexed
                .selected
                .iter()
                .map(|queued| queued.job.transition_id.to_string())
                .collect::<Vec<_>>();
            for id in legacy_ids.iter() {
                models.due.remove(id);
            }

            assert_eq!(indexed_ids, legacy_ids);
            models.assert_same_state();
        }
    }
}

#[test]
fn a_receive_does_not_examine_delayed_jobs_that_are_not_due() {
    // Arrange
    let mut models = Models::new();
    for index in 0..2_000 {
        let job = models.job(0, false);
        let due_at = models.now + ChronoDuration::hours(1) + ChronoDuration::seconds(index);
        models.indexed.push(job, 0, models.now, Some(due_at));
    }
    let ready = models.job(0, false);
    models.indexed.push(ready, 0, models.now, None);

    // Act
    let selection = models
        .indexed
        .select_due(1, models.now, Duration::from_secs(1));

    // Assert
    assert_eq!(selection.selected.len(), 1);
    assert!(selection.entries_examined <= 2);
    assert_eq!(models.indexed.scheduled_len(), 2_000);
}

/// Selects due candidates the way the queue did before it kept only the smallest ones.
fn sorted_due_keys(queue: &QueueState, now: DateTime<Utc>, limit: usize) -> Vec<ExecutionQueueKey> {
    let mut keys = queue
        .scheduled_executions
        .iter()
        .take_while(|(due_at, _)| *due_at <= now)
        .map(|(_, queue_key)| queue_key.clone())
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys.truncate(limit);
    keys
}

fn median_micros(mut samples: Vec<Duration>) -> f64 {
    samples.sort_unstable();
    samples[samples.len() / 2].as_secs_f64() * 1e6
}

/// Prints the time to choose the due executions of one batch with a full sort and with the bounded
/// selection. Run it in Release with `--ignored --nocapture`.
#[test]
#[ignore = "measurement"]
fn measure_due_selection_against_a_full_sort() {
    for due in [128usize, 1_024, 8_192] {
        let mut models = Models::new();
        let mut schedule = Schedule(0x9E37_79B9_7F4A_7C15);
        for index in 0..due {
            let job = models.job(index, false);
            let due_at = models.now + ChronoDuration::milliseconds(schedule.next(900) as i64 + 1);
            models.indexed.push(
                job,
                0,
                models.now + ChronoDuration::nanoseconds(index as i64),
                Some(due_at),
            );
        }
        let now = models.now + ChronoDuration::seconds(1);
        for limit in [1usize, 8, 32, 64, 256, 1_024] {
            let mut sorted = Vec::new();
            let mut bounded = Vec::new();
            for round in 0..101 {
                let mut run_sorted = || {
                    let started = StdInstant::now();
                    let keys = sorted_due_keys(&models.indexed, now, limit);
                    sorted.push(started.elapsed());
                    keys
                };
                let mut run_bounded = || {
                    let started = StdInstant::now();
                    let keys = SmallestCandidates::select(
                        models
                            .indexed
                            .scheduled_executions
                            .iter()
                            .take_while(|(due_at, _)| *due_at <= now)
                            .map(|(_, queue_key)| queue_key),
                        limit,
                    )
                    .selected
                    .into_iter()
                    .cloned()
                    .collect::<Vec<_>>();
                    bounded.push(started.elapsed());
                    keys
                };
                let (expected, actual) = if round % 2 == 0 {
                    let expected = run_sorted();
                    (expected, run_bounded())
                } else {
                    let actual = run_bounded();
                    (run_sorted(), actual)
                };
                assert_eq!(actual, expected);
            }
            println!(
                "due={due} limit={limit} sort_us={:.1} bounded_us={:.1}",
                median_micros(sorted),
                median_micros(bounded)
            );
        }
    }
}
