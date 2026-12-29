use std::env;
use std::error::Error;
use std::fs;
use std::io::{Error as IoError, ErrorKind};
use std::path::Path;
use std::process::Command;
use std::time::Instant;

use futures::TryStreamExt;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Row, query};

const WORKLOAD_REVISION: &str = "sql-extensions-conn04-v1";
const LANES: [&str; 4] = ["point_query", "batch", "transaction", "result_streaming"];
const SIZES: [usize; 3] = [1, 16, 256];

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn percentile(samples: &mut [u128], percentile: usize) -> u128 {
    samples.sort_unstable();
    let index = ((samples.len() - 1) * percentile).div_ceil(100);
    samples[index]
}

fn command_output(program: &str, args: &[&str]) -> Option<String> {
    if env::var("FLEKTOR_PROFILE_STEADY_STATE").as_deref() == Ok("1") {
        return None;
    }
    let output = Command::new(program).args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn profile_name() -> &'static str {
    if env::var("FLEKTOR_BENCH_PROFILE").as_deref() == Ok("profiling") {
        return "profiling";
    }
    if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    }
}

fn selected_size() -> Result<usize, Box<dyn Error>> {
    let size = env::var("FLEKTOR_BENCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(SIZES[0]);
    if !SIZES.contains(&size) {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_BENCH_SIZE must be 1, 16, or 256",
        )
        .into());
    }
    Ok(size)
}

fn lane_name() -> Result<&'static str, Box<dyn Error>> {
    let lane = env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| LANES[0].to_owned());
    LANES
        .iter()
        .copied()
        .find(|candidate| *candidate == lane)
        .ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("unknown SQL benchmark lane: {lane}"),
            )
            .into()
        })
}

fn statement_cache_capacity() -> Result<usize, Box<dyn Error>> {
    let capacity = env::var("FLEKTOR_BENCH_SQL_CACHE_CAPACITY")
        .ok()
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(0);
    if capacity > 256 {
        return Err(IoError::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_BENCH_SQL_CACHE_CAPACITY must be at most 256",
        )
        .into());
    }
    Ok(capacity)
}

fn output_path() -> Result<String, Box<dyn Error>> {
    let mut arguments = env::args().skip(1);
    while let Some(argument) = arguments.next() {
        if argument == "--output" {
            return arguments.next().ok_or_else(|| {
                IoError::new(ErrorKind::InvalidInput, "--output requires a path").into()
            });
        }
    }
    Ok(env::var("FLEKTOR_BENCH_OUTPUT")
        .unwrap_or_else(|_| "target/profiling/sql-results.json".into()))
}

fn workload_digest(lane: &str, size: usize, capacity: usize) -> String {
    let mut digest = Sha256::new();
    digest.update(WORKLOAD_REVISION.as_bytes());
    digest.update(lane.as_bytes());
    digest.update(size.to_be_bytes());
    digest.update(capacity.to_be_bytes());
    format!("sha256:{}", hex::encode(digest.finalize()))
}

async fn reset_sample(pool: &PgPool, lane: &str) -> Result<(), sqlx::Error> {
    if lane == "batch" {
        query("TRUNCATE TABLE flektor_sql_benchmark_items")
            .execute(pool)
            .await?;
    }
    Ok(())
}

async fn execute_sample(
    pool: &PgPool,
    lane: &str,
    size: usize,
) -> Result<(usize, usize), sqlx::Error> {
    match lane {
        "point_query" => {
            for _ in 0..size {
                let value: i32 = query("SELECT $1::int4 AS value")
                    .bind(7_i32)
                    .fetch_one(pool)
                    .await?
                    .try_get("value")?;
                assert_eq!(value, 7);
            }
            Ok((size, size))
        }
        "batch" => {
            let mut transaction = pool.begin().await?;
            for value in 0..size {
                query("INSERT INTO flektor_sql_benchmark_items(value) VALUES ($1)")
                    .bind(value as i32)
                    .execute(&mut *transaction)
                    .await?;
            }
            transaction.commit().await?;
            Ok((size, size + 2))
        }
        "transaction" => {
            let mut transaction = pool.begin().await?;
            let mut sum = 0_i64;
            for value in 0..size {
                let result: i32 = query("SELECT $1::int4 AS value")
                    .bind(value as i32)
                    .fetch_one(&mut *transaction)
                    .await?
                    .try_get("value")?;
                sum += i64::from(result);
            }
            transaction.commit().await?;
            assert_eq!(sum, (size as i64) * (size.saturating_sub(1) as i64) / 2);
            Ok((size, size + 2))
        }
        "result_streaming" => {
            let mut rows = query("SELECT value FROM generate_series(1, $1::int4) AS value")
                .bind(size as i32)
                .fetch(pool);
            let mut count = 0_usize;
            let mut sum = 0_i64;
            while let Some(row) = rows.try_next().await? {
                let value: i32 = row.try_get("value")?;
                count += 1;
                sum += i64::from(value);
            }
            assert_eq!(count, size);
            assert_eq!(sum, (size as i64) * (size as i64 + 1) / 2);
            Ok((count, 1))
        }
        _ => unreachable!("lane selection validates names"),
    }
}

#[cfg(feature = "alloc-profile")]
fn start_allocation_profile() -> Result<dhat::Profiler, Box<dyn Error>> {
    let output = env::var_os("FLEKTOR_DHAT_OUTPUT").ok_or_else(|| {
        IoError::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_DHAT_OUTPUT is required for SQL allocation profiling",
        )
    })?;
    if let Some(parent) = Path::new(&output).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    Ok(dhat::Profiler::builder().file_name(output).build())
}

#[cfg(feature = "alloc-profile")]
#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let lane = lane_name()?;
    let size = selected_size()?;
    let cache_capacity = statement_cache_capacity()?;
    let dsn = env::var("FLEKTOR_SQL_BENCH_DSN").map_err(|_| {
        IoError::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_SQL_BENCH_DSN must name a disposable PostgreSQL benchmark database",
        )
    })?;
    let options = dsn
        .parse::<PgConnectOptions>()?
        .statement_cache_capacity(cache_capacity);
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    query("CREATE TEMP TABLE IF NOT EXISTS flektor_sql_benchmark_items(value int4 NOT NULL)")
        .execute(&pool)
        .await?;

    let warmup = env_usize("FLEKTOR_BENCH_WARMUP", 5);
    let iterations = env_usize("FLEKTOR_BENCH_ITERATIONS", 50);
    for _ in 0..warmup {
        reset_sample(&pool, lane).await?;
        let _ = execute_sample(&pool, lane, size).await?;
    }
    #[cfg(feature = "alloc-profile")]
    let allocation_profile = if env::var("FLEKTOR_BENCH_ALLOC_PROFILE").as_deref() == Ok("1") {
        Some(start_allocation_profile()?)
    } else {
        None
    };

    let mut samples = Vec::with_capacity(iterations);
    let mut rows = 0_usize;
    let mut protocol_round_trips = 0_usize;
    for _ in 0..iterations {
        reset_sample(&pool, lane).await?;
        let sample_started = Instant::now();
        (rows, protocol_round_trips) = execute_sample(&pool, lane, size).await?;
        samples.push(sample_started.elapsed().as_nanos());
    }
    let elapsed_nanos = samples.iter().copied().sum::<u128>();
    #[cfg(feature = "alloc-profile")]
    drop(allocation_profile);

    let digest = workload_digest(lane, size, cache_capacity);
    let output_path = output_path()?;
    let result = json!({
        "schemaVersion": 3,
        "benchmark": "sql-provider",
        "workloadRevision": WORKLOAD_REVISION,
        "digest": digest,
        "iterations": iterations,
        "warmupIterations": warmup,
        "profile": profile_name(),
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "sql".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"])
            .and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty()),
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "boundary": "sqlx PostgreSQL direct pool; Host provider orchestration excluded",
        "measurements": [{
            "lane": lane,
            "size": size,
            "sizeUnit": "statements_or_rows",
            "p50Nanos": percentile(&mut samples.clone(), 50),
            "p95Nanos": percentile(&mut samples.clone(), 95),
            "p99Nanos": percentile(&mut samples.clone(), 99),
            "throughputCallsPerSecond": (iterations as f64) * 1_000_000_000.0
                / (elapsed_nanos.max(1) as f64),
            "payloadBytes": 0,
            "outputBytes": 0,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "cacheState": format!("statement-cache-capacity={cache_capacity}"),
            "counters": {
                "rowsPerSample": rows,
                "protocolRoundTripsPerSample": protocol_round_trips,
                "statementCacheCapacity": cache_capacity,
            }
        }]
    });
    if let Some(parent) = Path::new(&output_path).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    fs::write(&output_path, serde_json::to_vec_pretty(&result)?)?;
    println!("wrote {output_path}");
    pool.close().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{LANES, SIZES, percentile, workload_digest};

    #[test]
    fn sql_benchmark_lanes_and_sizes_are_stable() {
        assert_eq!(
            LANES,
            ["point_query", "batch", "transaction", "result_streaming"]
        );
        assert_eq!(SIZES, [1, 16, 256]);
        assert_eq!(
            workload_digest("point_query", 1, 0),
            workload_digest("point_query", 1, 0)
        );
        assert_ne!(
            workload_digest("point_query", 1, 0),
            workload_digest("point_query", 1, 100)
        );
    }

    #[test]
    fn percentile_is_deterministic_at_boundaries() {
        let mut values = [40, 10, 30, 20];
        assert_eq!(percentile(&mut values, 0), 10);
        assert_eq!(percentile(&mut values, 50), 30);
        assert_eq!(percentile(&mut values, 100), 40);
    }
}
