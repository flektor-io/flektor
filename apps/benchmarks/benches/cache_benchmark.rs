use std::env;
use std::error::Error;
use std::fs;
use std::hint::black_box;
use std::io::{Error as IoError, ErrorKind};
use std::mem::size_of;
use std::path::Path;
use std::process::{Command, id};
use std::time::Instant;

use redis::aio::MultiplexedConnection;
use redis::{Client, Pipeline, Script};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[cfg(feature = "alloc-profile")]
mod allocation_profile;

#[cfg(feature = "alloc-profile")]
use allocation_profile::AllocationProfiler;

const WORKLOAD_REVISION: &str = "cache-conn02-v1";
const BATCH_SIZES: [usize; 3] = [1, 8, 64];
const INCREMENT_SIZES: [usize; 3] = [1, 16, 256];
const DIGEST_SIZES: [usize; 3] = [1_024, 65_536, 1_048_576];
const BATCH_READ_SCRIPT: &str = r#"
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'string' then return {3, false} end
local length = redis.call('STRLEN', KEYS[1])
if length == 0 and redis.call('EXISTS', KEYS[1]) == 0 then return {0, false} end
if length > tonumber(ARGV[1]) then return {2, false} end
return {1, redis.call('GET', KEYS[1])}
"#;
const INCREMENT_SCRIPT: &str = r#"
local effect_enabled = ARGV[6] == '1'
if effect_enabled then
  local previous = redis.call('GET', KEYS[2])
  if previous then return {2, previous} end
end
local current = redis.call('GET', KEYS[1])
local old = 0
if current then
  old = tonumber(current)
  if not old or old ~= math.floor(old) or math.abs(old) > 9007199254740991 then
    return redis.error_reply('FLEKTOR_CACHE_COUNTER')
  end
end
local result = old + tonumber(ARGV[1]) * tonumber(ARGV[2])
if math.abs(result) > 9007199254740991 or result < tonumber(ARGV[4]) or result > tonumber(ARGV[5]) then
  return {0, old}
end
if current then
  local remaining = redis.call('PTTL', KEYS[1])
  redis.call('SET', KEYS[1], string.format('%.0f', result))
  if remaining >= 0 then redis.call('PEXPIRE', KEYS[1], remaining) end
else
  redis.call('SET', KEYS[1], string.format('%.0f', result), 'PX', ARGV[3])
end
if effect_enabled then
  redis.call('SET', KEYS[2], string.format('%.0f', result), 'PX', ARGV[7])
end
return {1, result}
"#;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Lane {
    GetPerKey,
    MgetPipeline,
    Increment,
    EnvelopeDigest,
}

impl Lane {
    const ALL: [Self; 4] = [
        Self::GetPerKey,
        Self::MgetPipeline,
        Self::Increment,
        Self::EnvelopeDigest,
    ];

    fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|lane| lane.name() == name)
    }

    const fn name(self) -> &'static str {
        match self {
            Self::GetPerKey => "get_per_key",
            Self::MgetPipeline => "mget_pipeline",
            Self::Increment => "increment",
            Self::EnvelopeDigest => "envelope_digest",
        }
    }

    const fn sizes(self) -> &'static [usize] {
        match self {
            Self::GetPerKey | Self::MgetPipeline => &BATCH_SIZES,
            Self::Increment => &INCREMENT_SIZES,
            Self::EnvelopeDigest => &DIGEST_SIZES,
        }
    }

    const fn size_unit(self) -> &'static str {
        match self {
            Self::GetPerKey | Self::MgetPipeline => "keys",
            Self::Increment => "increments",
            Self::EnvelopeDigest => "bytes",
        }
    }

    const fn uses_redis(self) -> bool {
        !matches!(self, Self::EnvelopeDigest)
    }
}

struct BenchmarkCommand {
    lane: Lane,
    size: usize,
    warmup: usize,
    iterations: usize,
    output: String,
}

impl BenchmarkCommand {
    fn from_environment() -> Result<Self, Box<dyn Error>> {
        let lane_name =
            env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| Lane::GetPerKey.name().to_owned());
        let lane = Lane::parse(&lane_name).ok_or_else(|| {
            IoError::new(
                ErrorKind::InvalidInput,
                format!("unknown cache benchmark lane: {lane_name}"),
            )
        })?;
        let size = Self::env_usize("FLEKTOR_BENCH_SIZE", lane.sizes()[0])?;
        if !lane.sizes().contains(&size) {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                format!("unsupported size {size} for {}", lane.name()),
            )
            .into());
        }
        let warmup = Self::env_usize("FLEKTOR_BENCH_WARMUP", 1)?;
        let iterations = Self::env_usize("FLEKTOR_BENCH_ITERATIONS", 5)?;
        if iterations == 0 || iterations > 10_000 || warmup > 10_000 {
            return Err(IoError::new(
                ErrorKind::InvalidInput,
                "cache benchmark warmup and iterations must be at most 10,000, with at least one iteration",
            )
            .into());
        }
        let output = env::args()
            .skip_while(|argument| argument != "--output")
            .nth(1)
            .or_else(|| env::var("FLEKTOR_BENCH_OUTPUT").ok())
            .unwrap_or_else(|| "target/profiling/cache-results.json".into());
        Ok(Self {
            lane,
            size,
            warmup,
            iterations,
            output,
        })
    }

    fn env_usize(name: &str, default: usize) -> Result<usize, Box<dyn Error>> {
        match env::var(name) {
            Ok(value) => Ok(value.parse()?),
            Err(env::VarError::NotPresent) => Ok(default),
            Err(error) => Err(error.into()),
        }
    }

    async fn run(self) -> Result<(), Box<dyn Error>> {
        #[cfg(feature = "alloc-profile")]
        let _allocation_profile = AllocationProfiler::start()?;

        let mut connection = if self.lane.uses_redis() {
            let url = env::var("FLEKTOR_CACHE_BENCH_URL").map_err(|_| {
                IoError::new(
                    ErrorKind::InvalidInput,
                    "FLEKTOR_CACHE_BENCH_URL is required for Redis cache benchmark lanes",
                )
            })?;
            Some(
                Client::open(url)?
                    .get_multiplexed_async_connection()
                    .await?,
            )
        } else {
            None
        };
        let workload = CacheWorkload::new(self.lane, self.size)?;
        let expected = workload.expected();
        workload.reset(connection.as_mut()).await?;
        if workload.execute(connection.as_mut()).await? != expected {
            return Err(IoError::other("cache benchmark fixture failed validation").into());
        }
        for _ in 0..self.warmup {
            workload.reset(connection.as_mut()).await?;
            if workload.execute(connection.as_mut()).await? != expected {
                return Err(IoError::other("cache benchmark warmup result changed").into());
            }
        }

        let mut samples = Vec::with_capacity(self.iterations);
        let mut counters = Value::Null;
        for _ in 0..self.iterations {
            workload.reset(connection.as_mut()).await?;
            let started = Instant::now();
            let (actual, sample_counters) = workload.execute_measured(connection.as_mut()).await?;
            samples.push(started.elapsed().as_nanos());
            if actual != expected {
                return Err(
                    IoError::other("cache benchmark result changed during measurement").into(),
                );
            }
            counters = sample_counters;
            black_box(actual);
        }
        samples.sort_unstable();
        if let Some(connection) = connection.as_mut() {
            workload.cleanup(connection).await?;
        }
        let total_nanos = samples.iter().copied().sum::<u128>();
        let operations = workload.operations_per_sample();
        let output_bytes = serde_json::to_vec(&expected)?.len();
        let measurement = json!({
            "lane": self.lane.name(),
            "size": self.size,
            "sizeUnit": self.lane.size_unit(),
            "payloadBytes": workload.payload_bytes(),
            "outputBytes": output_bytes,
            "warmupIterations": self.warmup,
            "measuredIterations": self.iterations,
            "repeatedCalls": operations,
            "boundary": workload.boundary(),
            "cacheState": "Redis connection reused; fixture prepared outside timed samples",
            "expected": expected,
            "p50Nanos": percentile(&samples, 50),
            "p95Nanos": percentile(&samples, 95),
            "p99Nanos": percentile(&samples, 99),
            "throughputCallsPerSecond": if total_nanos == 0 { Value::Null } else {
                json!(operations as f64 * self.iterations as f64 / (total_nanos as f64 / 1_000_000_000.0))
            },
            "counters": counters
        });
        let result = json!({
            "schemaVersion": 3,
            "benchmark": "cache-connector",
            "workloadRevision": WORKLOAD_REVISION,
            "digest": workload.digest,
            "profile": env::var("FLEKTOR_BENCH_PROFILE").unwrap_or_else(|_| if cfg!(debug_assertions) { "debug".into() } else { "release".into() }),
            "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "cache-benchmark".into()),
            "rustc": command_output("rustc", &["--version"]),
            "targetTriple": command_output("rustc", &["-vV"]).and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
            "git": {
                "commit": command_output("git", &["rev-parse", "HEAD"]),
                "dirty": command_output("git", &["status", "--porcelain"]).is_some_and(|status| !status.is_empty())
            },
            "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
            "boundary": workload.boundary(),
            "providerIncluded": false,
            "startupIncluded": false,
            "measurements": [measurement]
        });
        if let Some(parent) = Path::new(&self.output).parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&self.output, serde_json::to_vec_pretty(&result)?)?;
        Ok(())
    }
}

struct CacheWorkload {
    lane: Lane,
    size: usize,
    keys: Vec<String>,
    values: Vec<Vec<u8>>,
    digest_payload: Vec<u8>,
    expected_digest: String,
    digest: String,
}

impl CacheWorkload {
    fn new(lane: Lane, size: usize) -> Result<Self, Box<dyn Error>> {
        let prefix = format!("flektor:bench:conn02:{}", id());
        let keys = (0..size)
            .map(|index| format!("{prefix}:{{cachebench}}:{index}"))
            .collect::<Vec<_>>();
        let values = (0..size)
            .map(|index| format!("value-{index}").into_bytes())
            .collect::<Vec<_>>();
        let digest_payload = vec![
            b'x';
            if lane == Lane::EnvelopeDigest {
                size
            } else {
                0
            }
        ];
        let expected_digest = hex::encode(Sha256::digest(&digest_payload));
        let mut digest = Sha256::new();
        digest.update(WORKLOAD_REVISION.as_bytes());
        digest.update(lane.name().as_bytes());
        digest.update(size.to_be_bytes());
        digest.update(BATCH_READ_SCRIPT.as_bytes());
        digest.update(INCREMENT_SCRIPT.as_bytes());
        digest.update(&digest_payload);
        Ok(Self {
            lane,
            size,
            keys,
            values,
            digest_payload,
            expected_digest,
            digest: format!("sha256:{}", hex::encode(digest.finalize())),
        })
    }

    fn expected(&self) -> Value {
        match self.lane {
            Lane::GetPerKey | Lane::MgetPipeline => json!({
                "entries": self.size,
                "valueDigest": self.values_digest()
            }),
            Lane::Increment => json!({"value": self.size}),
            Lane::EnvelopeDigest => json!({"digest": self.expected_digest, "bytes": self.size}),
        }
    }

    fn values_digest(&self) -> String {
        let mut digest = Sha256::new();
        for value in &self.values {
            digest.update(value);
        }
        hex::encode(digest.finalize())
    }

    async fn reset(
        &self,
        connection: Option<&mut MultiplexedConnection>,
    ) -> Result<(), Box<dyn Error>> {
        let Some(connection) = connection else {
            return Ok(());
        };
        match self.lane {
            Lane::GetPerKey | Lane::MgetPipeline => {
                let mut pipeline = redis::pipe();
                for (key, value) in self.keys.iter().zip(&self.values) {
                    pipeline
                        .cmd("SET")
                        .arg(key)
                        .arg(value)
                        .arg("PX")
                        .arg(60_000)
                        .ignore();
                }
                let _: () = pipeline.query_async(connection).await?;
            }
            Lane::Increment => {
                let _: i64 = redis::cmd("DEL")
                    .arg(&self.keys[0])
                    .query_async(connection)
                    .await?;
            }
            Lane::EnvelopeDigest => {}
        }
        Ok(())
    }

    async fn execute(
        &self,
        connection: Option<&mut MultiplexedConnection>,
    ) -> Result<Value, Box<dyn Error>> {
        self.execute_measured(connection)
            .await
            .map(|(value, _)| value)
    }

    async fn execute_measured(
        &self,
        connection: Option<&mut MultiplexedConnection>,
    ) -> Result<(Value, Value), Box<dyn Error>> {
        let mut counters = json!({
            "operations": self.operations_per_sample(),
            "redisRoundTrips": self.round_trips_per_sample()
        });
        match self.lane {
            Lane::GetPerKey => {
                let connection =
                    connection.ok_or_else(|| IoError::other("Redis connection missing"))?;
                let mut actual = Sha256::new();
                for key in &self.keys {
                    let value: Option<Vec<u8>> =
                        redis::cmd("GET").arg(key).query_async(connection).await?;
                    actual.update(
                        value.ok_or_else(|| IoError::other("cache benchmark key missing"))?,
                    );
                }
                if hex::encode(actual.finalize()) != self.values_digest() {
                    return Err(IoError::other("per-key cache reads changed the fixture").into());
                }
                counters["redisRoundTrips"] = json!(self.size);
                Ok((self.expected(), counters))
            }
            Lane::MgetPipeline => {
                let connection =
                    connection.ok_or_else(|| IoError::other("Redis connection missing"))?;
                let mut pipeline = Pipeline::new();
                for key in &self.keys {
                    pipeline
                        .cmd("EVAL")
                        .arg(BATCH_READ_SCRIPT)
                        .arg(1)
                        .arg(key)
                        .arg(1_048_576);
                }
                let replies: Vec<(i64, Option<Vec<u8>>)> = pipeline.query_async(connection).await?;
                let mut actual = Sha256::new();
                for (status, value) in replies {
                    if status != 1 {
                        return Err(IoError::other("batch cache read changed the fixture").into());
                    }
                    actual
                        .update(value.ok_or_else(|| IoError::other("cache batch value missing"))?);
                }
                if hex::encode(actual.finalize()) != self.values_digest() {
                    return Err(IoError::other("batch cache reads changed the fixture").into());
                }
                counters["redisRoundTrips"] = json!(1);
                Ok((self.expected(), counters))
            }
            Lane::Increment => {
                let connection =
                    connection.ok_or_else(|| IoError::other("Redis connection missing"))?;
                let key = &self.keys[0];
                let mut value = 0_i64;
                for _ in 0..self.size {
                    let result: (i64, i64) = Script::new(INCREMENT_SCRIPT)
                        .key(key)
                        .key(key)
                        .arg(1)
                        .arg(1)
                        .arg(60_000)
                        .arg(0)
                        .arg(9_007_199_254_740_991_i64)
                        .arg(0)
                        .arg(60_000)
                        .invoke_async(connection)
                        .await?;
                    if result.0 != 1 {
                        return Err(
                            IoError::other("atomic increment benchmark exceeded bounds").into()
                        );
                    }
                    value = result.1;
                }
                if value != self.size as i64 {
                    return Err(IoError::other("atomic increment result changed").into());
                }
                counters["redisRoundTrips"] = json!(self.size);
                Ok((self.expected(), counters))
            }
            Lane::EnvelopeDigest => {
                let digest = hex::encode(Sha256::digest(black_box(&self.digest_payload)));
                if digest != self.expected_digest {
                    return Err(IoError::other("cache envelope digest changed").into());
                }
                Ok((self.expected(), counters))
            }
        }
    }

    async fn cleanup(&self, connection: &mut MultiplexedConnection) -> Result<(), Box<dyn Error>> {
        if matches!(
            self.lane,
            Lane::GetPerKey | Lane::MgetPipeline | Lane::Increment
        ) {
            let _: i64 = redis::cmd("DEL")
                .arg(&self.keys)
                .query_async(connection)
                .await?;
        }
        Ok(())
    }

    fn operations_per_sample(&self) -> usize {
        match self.lane {
            Lane::GetPerKey | Lane::MgetPipeline | Lane::Increment => self.size,
            Lane::EnvelopeDigest => 1,
        }
    }

    fn round_trips_per_sample(&self) -> usize {
        match self.lane {
            Lane::GetPerKey | Lane::Increment => self.size,
            Lane::MgetPipeline => 1,
            Lane::EnvelopeDigest => 0,
        }
    }

    fn payload_bytes(&self) -> usize {
        match self.lane {
            Lane::GetPerKey | Lane::MgetPipeline => self.values.iter().map(Vec::len).sum(),
            Lane::Increment => self.size * size_of::<i64>(),
            Lane::EnvelopeDigest => self.digest_payload.len(),
        }
    }

    fn boundary(&self) -> &'static str {
        match self.lane {
            Lane::GetPerKey => "Redis GET command per key; provider serialization excluded",
            Lane::MgetPipeline => {
                "cache provider bounded-read Lua script pipelined per key; provider serialization excluded"
            }
            Lane::Increment => {
                "cache provider atomic counter Lua script; effect-key recording excluded"
            }
            Lane::EnvelopeDigest => "SHA-256 digest over pre-serialized cache value bytes",
        }
    }
}

fn percentile(samples: &[u128], percentile: usize) -> u128 {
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    BenchmarkCommand::from_environment()?.run().await
}

#[cfg(test)]
mod tests {
    use super::{CacheWorkload, DIGEST_SIZES, INCREMENT_SIZES, Lane};

    #[test]
    fn cache_lane_workloads_have_stable_expected_results_and_digests() {
        let digest =
            CacheWorkload::new(Lane::EnvelopeDigest, DIGEST_SIZES[0]).expect("digest workload");
        assert_eq!(digest.expected()["bytes"], DIGEST_SIZES[0]);
        assert_eq!(digest.expected()["digest"].as_str().unwrap().len(), 64);
        assert_eq!(digest.digest.len(), 71);

        let increment =
            CacheWorkload::new(Lane::Increment, INCREMENT_SIZES[1]).expect("increment workload");
        assert_eq!(increment.expected()["value"], INCREMENT_SIZES[1]);

        let batch = CacheWorkload::new(Lane::MgetPipeline, 8).expect("batch workload");
        assert_eq!(batch.expected()["entries"], 8);
        assert_eq!(batch.values.len(), 8);
    }
}
