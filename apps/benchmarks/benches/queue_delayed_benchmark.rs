//! PERF-21 WP4: receive cost of the volatile job queue while it holds many delayed jobs.
//!
//! Each cell seeds D delayed jobs (timers due in the future), then measures three receive paths on
//! the same queue: one ready job received while the delayed jobs are queued, a receive that finds
//! only delayed jobs, and an idle wait that ends at its deadline. The delayed set is the part of the
//! queue that `select_due` and `earliest_due_at` walk, so the cost of each path against D shows
//! whether those walks matter at the sizes adopters run.

use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::process::Command;
use std::time::{Duration, Instant};

use flektor_contracts::domain::context::{
    DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use flektor_contracts::domain::state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION};
use flektor_contracts::ports::{JobConsumer, JobQueue};
use flektor_runtime::local::volatile::VolatileJobQueue;
use serde_json::{Value, json};
use tokio::runtime::Builder;

const WORKLOAD_REVISION: &str = "perf21-delayed-queue-v1";
const DEFAULT_DELAYED: [usize; 3] = [0, 10_000, 100_000];
const READY_CYCLES: usize = 2_000;
const EMPTY_CYCLES: usize = 200;
const IDLE_CYCLES: usize = 100;
const IDLE_WAIT: Duration = Duration::from_millis(1);
const DELAY_BASE_SECONDS: u64 = 3_600;
const DELAY_SPREAD_SECONDS: u64 = 600;
const SPARE_CAPACITY: usize = 1_024;

struct JobFactory;

impl JobFactory {
    fn job(name: &str) -> Result<Job, Box<dyn Error>> {
        Ok(Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new("queue-benchmark", "run-0")?,
            invocation_id: InvocationId::new(format!("inv-{name}"))?,
            namespace: "tenant".into(),
            environment: "benchmark".into(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(format!("transition-{name}"))?,
            node: JobNodeRef::named(name)?,
            kind: JobKind::Run,
        })
    }
}

struct Percentiles(Vec<u128>);

impl Percentiles {
    fn json(mut self) -> Value {
        self.0.sort_unstable();
        let last = self.0.len() - 1;
        json!({
            "samples": self.0.len(),
            "p50Nanos": self.0[last / 2],
            "p95Nanos": self.0[last * 95 / 100],
            "p99Nanos": self.0[last * 99 / 100],
            "maxNanos": self.0[last],
        })
    }
}

struct Cell {
    delayed: usize,
}

impl Cell {
    async fn run(&self) -> Result<Value, Box<dyn Error>> {
        let queue = VolatileJobQueue::new(self.delayed + SPARE_CAPACITY);
        let context = NodeContext::new();
        let seeding = self.seed(&queue, &context).await?;
        let ready = self.measure_ready(&queue, &context).await?;
        let empty = self.measure_empty(&queue, &context).await?;
        let idle = self.measure_idle(&queue, &context).await?;
        Ok(json!({
            "delayedJobs": self.delayed,
            "seedNanosPerJob": seeding,
            "receiveReady": ready,
            "receiveOnlyDelayed": empty,
            "idleWait": idle,
        }))
    }

    async fn seed(
        &self,
        queue: &VolatileJobQueue,
        context: &NodeContext,
    ) -> Result<u128, Box<dyn Error>> {
        let started = Instant::now();
        for index in 0..self.delayed {
            let delay = Duration::from_secs(
                DELAY_BASE_SECONDS + (index as u64 * 7919) % DELAY_SPREAD_SECONDS,
            );
            queue
                .enqueue_after(
                    context,
                    JobFactory::job(&format!("delayed-{index}"))?,
                    delay,
                )
                .await?;
        }
        Ok(started.elapsed().as_nanos() / self.delayed.max(1) as u128)
    }

    async fn measure_ready(
        &self,
        queue: &VolatileJobQueue,
        context: &NodeContext,
    ) -> Result<Value, Box<dyn Error>> {
        let mut samples = Vec::with_capacity(READY_CYCLES);
        for index in 0..READY_CYCLES {
            queue
                .enqueue(context, JobFactory::job(&format!("ready-{index}"))?)
                .await?;
            let started = Instant::now();
            let deliveries = queue.receive_batch(context, 1).await?;
            samples.push(started.elapsed().as_nanos());
            for delivery in black_box(deliveries) {
                delivery.control.ack(context).await?;
            }
        }
        Ok(Percentiles(samples).json())
    }

    async fn measure_empty(
        &self,
        queue: &VolatileJobQueue,
        context: &NodeContext,
    ) -> Result<Value, Box<dyn Error>> {
        let mut samples = Vec::with_capacity(EMPTY_CYCLES);
        for _ in 0..EMPTY_CYCLES {
            let started = Instant::now();
            let deliveries = queue.receive_batch(context, 1).await?;
            samples.push(started.elapsed().as_nanos());
            black_box(deliveries);
        }
        Ok(Percentiles(samples).json())
    }

    async fn measure_idle(
        &self,
        queue: &VolatileJobQueue,
        context: &NodeContext,
    ) -> Result<Value, Box<dyn Error>> {
        let mut samples = Vec::with_capacity(IDLE_CYCLES);
        for _ in 0..IDLE_CYCLES {
            let started = Instant::now();
            let deliveries = queue.receive_batch_wait(context, 1, IDLE_WAIT).await?;
            samples.push(started.elapsed().as_nanos());
            black_box(deliveries);
        }
        Ok(Percentiles(samples).json())
    }
}

struct Environment;

impl Environment {
    fn list(name: &str, default: &[usize]) -> Result<Vec<usize>, Box<dyn Error>> {
        match env::var(name) {
            Ok(value) => Ok(value
                .split(',')
                .map(|item| item.trim().parse::<usize>())
                .collect::<Result<_, _>>()?),
            Err(_) => Ok(default.to_vec()),
        }
    }

    fn command(program: &str, args: &[&str]) -> Option<String> {
        let output = Command::new(program).args(args).output().ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8(output.stdout).ok())
            .flatten()
            .map(|value| value.trim().to_owned())
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let delayed = Environment::list("FLEKTOR_BENCH_DELAYED", &DEFAULT_DELAYED)?;
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let mut cells = Vec::new();
    for count in delayed {
        let result = runtime.block_on(Cell { delayed: count }.run())?;
        eprintln!("{result}");
        cells.push(result);
    }
    let report = json!({
        "benchmark": "queue_delayed",
        "workloadRevision": WORKLOAD_REVISION,
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "rustc": Environment::command("rustc", &["--version"]),
        "git": {
            "commit": Environment::command("git", &["rev-parse", "HEAD"]),
            "dirty": Environment::command("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty()),
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "readyCycles": READY_CYCLES,
        "emptyCycles": EMPTY_CYCLES,
        "idleCycles": IDLE_CYCLES,
        "idleWaitNanos": IDLE_WAIT.as_nanos(),
        "cells": cells,
    });
    let text = serde_json::to_string_pretty(&report)?;
    match env::var("FLEKTOR_BENCH_OUTPUT") {
        Ok(path) => fs::write(path, text)?,
        Err(_) => println!("{text}"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Cell, JobFactory, Percentiles};
    use serde_json::json;

    #[test]
    fn percentiles_sort_the_samples_before_reading_them() {
        // Arrange
        let samples = Percentiles(vec![30, 10, 20, 40, 50]);

        // Act
        let report = samples.json();

        // Assert
        assert_eq!(report["p50Nanos"], json!(30));
        assert_eq!(report["maxNanos"], json!(50));
    }

    #[test]
    fn job_factory_builds_distinct_transition_ids() {
        // Arrange / Act
        let first = JobFactory::job("a").expect("job");
        let second = JobFactory::job("b").expect("job");

        // Assert
        assert_ne!(first.transition_id, second.transition_id);
    }

    #[tokio::test]
    async fn cell_reports_every_receive_path() {
        // Arrange
        let cell = Cell { delayed: 64 };

        // Act
        let report = cell.run().await.expect("cell runs");

        // Assert
        assert_eq!(report["delayedJobs"], json!(64));
        assert_eq!(report["receiveReady"]["samples"], json!(2_000));
        assert_eq!(report["receiveOnlyDelayed"]["samples"], json!(200));
        assert_eq!(report["idleWait"]["samples"], json!(100));
    }
}
