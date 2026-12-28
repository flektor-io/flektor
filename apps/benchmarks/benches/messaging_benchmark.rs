use std::env;
use std::error::Error;
use std::fs;
use std::io::{self, ErrorKind};
use std::net::IpAddr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use flektor_contracts::ports::{
    EgressAuthorizer, EgressError, EgressPolicy, EgressRequest, EgressResolver, OriginRule,
    PolicyEgressAuthorizer,
};
use flektor_plugin_sdk::{CapabilityInvoker, OperatorError, SecretHandleResolver};
use flektor_provider_messaging::KafkaMessagingProvider;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::config::ClientConfig;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const WORKLOAD_REVISION: &str = "messaging-conn03-v1";
const LANES: [&str; 2] = ["single_publish", "batch_publish"];
const SIZES: [usize; 3] = [1, 16, 64];
const PAYLOAD_BYTES: usize = 1024;
const PUBLISH_CAPABILITY: &str = "flektor.messaging.publish.v1";
const PUBLISH_BATCH_CAPABILITY: &str = "flektor.messaging.publish_batch.v1";
const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";

fn environment_usize(name: &str, default: usize) -> Result<usize, Box<dyn Error>> {
    match env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error.into()),
    }
}

fn lane_name() -> Result<&'static str, Box<dyn Error>> {
    let requested = env::var("FLEKTOR_BENCH_LANE").unwrap_or_else(|_| LANES[0].to_owned());
    LANES
        .iter()
        .copied()
        .find(|lane| *lane == requested)
        .ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidInput,
                format!("unsupported messaging benchmark lane: {requested}"),
            )
            .into()
        })
}

fn output_path() -> Result<String, Box<dyn Error>> {
    let mut arguments = env::args().skip(1);
    while let Some(argument) = arguments.next() {
        if argument == "--output" {
            return arguments.next().ok_or_else(|| {
                io::Error::new(ErrorKind::InvalidInput, "--output requires a path").into()
            });
        }
    }
    Ok(env::var("FLEKTOR_BENCH_OUTPUT")
        .unwrap_or_else(|_| "target/profiling/messaging-results.json".into()))
}

fn percentile(samples: &[u128], percentile: usize) -> u128 {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    sorted[((sorted.len() - 1) * percentile).div_ceil(100)]
}

fn command_output(program: &str, arguments: &[&str]) -> Option<String> {
    if env::var("FLEKTOR_PROFILE_STEADY_STATE").as_deref() == Ok("1") {
        return None;
    }
    let output = Command::new(program).args(arguments).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?.trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn workload_digest(size: usize) -> String {
    let mut digest = Sha256::new();
    digest.update(WORKLOAD_REVISION.as_bytes());
    digest.update(size.to_be_bytes());
    digest.update(PAYLOAD_BYTES.to_be_bytes());
    digest.update(vec![b'x'; PAYLOAD_BYTES]);
    format!("sha256:{}", hex::encode(digest.finalize()))
}

fn effect_key(sequence: usize, index: usize, size: usize) -> String {
    let mut identity =
        u64::try_from(sequence.saturating_mul(size).saturating_add(index)).unwrap_or(u64::MAX);
    let mut suffix = [b'a'; 8];
    for character in suffix.iter_mut().rev() {
        *character = ALPHABET[(identity & 31) as usize];
        identity >>= 5;
    }
    format!(
        "fx:v1:{}{}",
        "a".repeat(44),
        String::from_utf8_lossy(&suffix)
    )
}

fn message_payload() -> Value {
    json!({
        "kind": "inline",
        "value": {"data": "x".repeat(PAYLOAD_BYTES)}
    })
}

struct NoSecrets;

impl SecretHandleResolver for NoSecrets {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        Err(OperatorError::new(
            "benchmark.secret_not_configured",
            "the plaintext Kafka benchmark does not use secret handles",
        ))
    }
}

struct LoopbackEgressResolver;

#[async_trait]
impl EgressResolver for LoopbackEgressResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        let address = host
            .parse::<IpAddr>()
            .map_err(|_| EgressError::MissingHost)?;
        if !address.is_loopback() {
            return Err(EgressError::PrivateAddress {
                host: host.to_owned(),
                reason: "benchmark broker must be loopback",
            });
        }
        Ok(vec![address])
    }
}

async fn execute_sample(
    provider: &KafkaMessagingProvider,
    lane: &str,
    topic: &str,
    size: usize,
    sequence: usize,
) -> Result<(), Box<dyn Error>> {
    if lane == "single_publish" {
        for index in 0..size {
            let receipt = CapabilityInvoker::invoke(
                provider,
                PUBLISH_CAPABILITY,
                json!({
                    "resource": "benchmark",
                    "destination": topic,
                    "headers": {},
                    "payload": message_payload(),
                    "effect_key": effect_key(sequence, index, size)
                }),
            )
            .await?;
            if receipt.get("effectKey").is_none_or(Value::is_null) {
                return Err(io::Error::other("single publish did not return a receipt").into());
            }
        }
        return Ok(());
    }

    let messages = (0..size)
        .map(|index| {
            json!({
                "destination": topic,
                "headers": {},
                "payload": message_payload(),
                "effect_key": effect_key(sequence, index, size)
            })
        })
        .collect::<Vec<_>>();
    let response = CapabilityInvoker::invoke(
        provider,
        PUBLISH_BATCH_CAPABILITY,
        json!({"resource": "benchmark", "messages": messages}),
    )
    .await?;
    let results = response
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| io::Error::other("batch publish did not return ordered results"))?;
    if results.len() != size
        || results.iter().any(|result| {
            result
                .get("receipt")
                .and_then(|receipt| receipt.get("effectKey"))
                .is_none()
        })
    {
        return Err(io::Error::other("batch publish did not confirm every message").into());
    }
    Ok(())
}

#[cfg(feature = "alloc-profile")]
fn start_allocation_profile() -> Result<dhat::Profiler, Box<dyn Error>> {
    let output = env::var_os("FLEKTOR_DHAT_OUTPUT").ok_or_else(|| {
        io::Error::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_DHAT_OUTPUT is required for messaging allocation profiling",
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
    let size = environment_usize("FLEKTOR_BENCH_SIZE", SIZES[0])?;
    if !SIZES.contains(&size) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_BENCH_SIZE must be 1, 16, or 64",
        )
        .into());
    }
    let warmup = environment_usize("FLEKTOR_BENCH_WARMUP", 5)?;
    let iterations = environment_usize("FLEKTOR_BENCH_ITERATIONS", 50)?;
    if iterations == 0 {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_BENCH_ITERATIONS must be positive",
        )
        .into());
    }
    let bootstrap = env::var("FLEKTOR_MESSAGING_BENCH_BOOTSTRAP").map_err(|_| {
        io::Error::new(
            ErrorKind::InvalidInput,
            "FLEKTOR_MESSAGING_BENCH_BOOTSTRAP must name one disposable Kafka bootstrap server",
        )
    })?;
    let origin = url::Url::parse(&format!("kafka://{bootstrap}"))?;
    let host = origin
        .host_str()
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "Kafka bootstrap has no host"))?;
    let port = origin.port().unwrap_or(9092);
    if !host
        .parse::<IpAddr>()
        .is_ok_and(|address| address.is_loopback())
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "messaging benchmark bootstrap must be a loopback IP literal",
        )
        .into());
    }
    let topic = format!(
        "flektor.messaging.bench.{}",
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );

    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", host, Some(port)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackEgressResolver));
    egress
        .authorize(EgressRequest::new(origin, "CREATE_TOPIC"))
        .await?;

    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()?;
    let created = admin
        .create_topics(
            &[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await?;
    created
        .first()
        .ok_or_else(|| io::Error::other("Kafka did not return the created benchmark topic"))?
        .as_ref()
        .map_err(|_| io::Error::other("Kafka did not create the benchmark topic"))?;

    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "benchmark": {
                    "bootstrapServers": [bootstrap],
                    "security": {"mode": "plaintext"},
                    "maxBytes": 65536,
                    "maxInFlight": 128,
                    "maxInFlightBytes": 16777216,
                    "deliveryTimeoutMs": 30000
                }
            }
        }),
        Arc::new(NoSecrets),
        egress,
        None,
    )?;

    for sequence in 0..warmup {
        execute_sample(&provider, lane, &topic, size, sequence).await?;
    }

    #[cfg(feature = "alloc-profile")]
    let allocation_profile = if env::var("FLEKTOR_BENCH_ALLOC_PROFILE").as_deref() == Ok("1") {
        Some(start_allocation_profile()?)
    } else {
        None
    };

    let mut samples = Vec::with_capacity(iterations);
    for iteration in 0..iterations {
        let started = Instant::now();
        execute_sample(&provider, lane, &topic, size, warmup + iteration).await?;
        samples.push(started.elapsed().as_nanos());
    }
    let total_nanos = samples.iter().copied().sum::<u128>();
    #[cfg(feature = "alloc-profile")]
    drop(allocation_profile);

    drop(provider);
    let _ = admin
        .delete_topics(&[topic.as_str()], &AdminOptions::new())
        .await;
    let output = output_path()?;
    let result = json!({
        "schemaVersion": 3,
        "benchmark": "messaging-provider",
        "workloadRevision": WORKLOAD_REVISION,
        "digest": workload_digest(size),
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "featureSet": env::var("FLEKTOR_BENCH_FEATURES").unwrap_or_else(|_| "messaging".into()),
        "rustc": command_output("rustc", &["--version"]),
        "targetTriple": command_output("rustc", &["-vV"])
            .and_then(|value| value.lines().find_map(|line| line.strip_prefix("host: ")).map(str::to_owned)),
        "git": {
            "commit": command_output("git", &["rev-parse", "HEAD"]),
            "dirty": command_output("git", &["status", "--porcelain"])
                .is_some_and(|status| !status.is_empty()),
        },
        "platform": {"os": env::consts::OS, "arch": env::consts::ARCH},
        "boundary": "Kafka provider publish through one persistent plaintext producer",
        "measurements": [{
            "lane": lane,
            "size": size,
            "sizeUnit": "messages",
            "payloadBytes": size * PAYLOAD_BYTES,
            "outputBytes": 0,
            "warmupIterations": warmup,
            "measuredIterations": iterations,
            "cacheState": "provider and producer reused; one-partition topic",
            "p50Nanos": percentile(&samples, 50),
            "p95Nanos": percentile(&samples, 95),
            "p99Nanos": percentile(&samples, 99),
            "throughputMessagesPerSecond":
                (iterations * size) as f64 * 1_000_000_000.0 / (total_nanos.max(1) as f64),
            "counters": {
                "messagesPerSample": size,
                "logicalProviderRoundTripsPerSample": if lane == "single_publish" { size } else { 1 },
                "confirmedMessagesPerSample": size,
                "wireProtocolRoundTrips": null,
            }
        }]
    });
    if let Some(parent) = Path::new(&output).parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    fs::write(&output, serde_json::to_vec_pretty(&result)?)?;
    println!("wrote {output}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::{LANES, PAYLOAD_BYTES, SIZES, effect_key, workload_digest};

    #[test]
    fn lanes_compare_the_same_message_sizes() {
        assert_eq!(LANES, ["single_publish", "batch_publish"]);
        assert_eq!(SIZES, [1, 16, 64]);
        assert_eq!(PAYLOAD_BYTES, 1024);
        assert_eq!(workload_digest(64), workload_digest(64));
        assert_ne!(workload_digest(16), workload_digest(64));
    }

    #[test]
    fn generated_effect_keys_are_distinct_and_valid_for_provider() {
        let first = effect_key(0, 0, 16);
        let second = effect_key(0, 1, 16);
        assert_ne!(first, second);
        assert!(first.strip_prefix("fx:v1:").is_some_and(|digest| {
            digest.len() == 52
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || (b'2'..=b'7').contains(&byte))
        }));
    }
}
