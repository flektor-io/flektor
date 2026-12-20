#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
architecture="${FLEKTOR_BENCH_ARCH:-$(uname -m)}"
vcpus="${FLEKTOR_BENCH_VCPUS:-2}"
nodes="${FLEKTOR_BENCH_NODES:-120}"
response_bytes="${FLEKTOR_BENCH_RESPONSE_BYTES:-51200}"
rate="${FLEKTOR_BENCH_RATE:-50}"
clients="${FLEKTOR_BENCH_CLIENTS:-$((rate * 2))}"
warmup="${FLEKTOR_BENCH_WARMUP:-60}"
seconds="${FLEKTOR_BENCH_SECONDS:-600}"
seed="${FLEKTOR_BENCH_SEED:-39}"
lane="${FLEKTOR_BENCH_LANE:-decision_load}"
features="${FLEKTOR_BENCH_FEATURES:-decision-workflow}"
output="${FLEKTOR_BENCH_OUTPUT:-$repo_root/target/profiling/perf10-${architecture}-${vcpus}vcpu.json}"
image_tag="${FLEKTOR_BENCH_IMAGE_TAG:-flektor-perf10:${architecture}-local}"
tuning_env=()
if [[ -n "${FLEKTOR_BENCH_WORKER_CONCURRENCY:-}" ]]; then
  tuning_env+=(--env "FLEKTOR_BENCH_WORKER_CONCURRENCY=$FLEKTOR_BENCH_WORKER_CONCURRENCY")
fi
if [[ -n "${FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES:-}" ]]; then
  tuning_env+=(--env "FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES=$FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES")
fi
if [[ -n "${FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY:-}" ]]; then
  tuning_env+=(--env "FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=$FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY")
fi
if [[ -n "${FLEKTOR_BENCH_HTTP_DESTINATION_RPS:-}" ]]; then
  tuning_env+=(--env "FLEKTOR_BENCH_HTTP_DESTINATION_RPS=$FLEKTOR_BENCH_HTTP_DESTINATION_RPS")
fi
if [[ -n "${FLEKTOR_BENCH_CLIENT_THREADS:-}" ]]; then
  tuning_env+=(--env "FLEKTOR_BENCH_CLIENT_THREADS=$FLEKTOR_BENCH_CLIENT_THREADS")
fi
for stress_variable in FLEKTOR_BENCH_RATE_SCHEDULE FLEKTOR_BENCH_FAULT_ERROR_RATIO \
  FLEKTOR_BENCH_FAULT_SLOW_RATIO FLEKTOR_BENCH_FAULT_SLOW_MS FLEKTOR_BENCH_RESTART_AT_SECONDS \
  FLEKTOR_BENCH_STORE FLEKTOR_BENCH_POSTGRES_URL; do
  if [[ -n "${!stress_variable:-}" ]]; then
    tuning_env+=(--env "$stress_variable=${!stress_variable}")
  fi
done
source_commit="$(git -C "$repo_root" rev-parse HEAD)"
source_status="$(git -C "$repo_root" status --porcelain)"
if [[ -n "$source_status" ]]; then source_dirty="true"; else source_dirty="false"; fi

case "$architecture" in
  x86_64|amd64) platform="linux/amd64" ;;
  aarch64|arm64) platform="linux/arm64" ;;
  *) printf '%s\n' "FLEKTOR_BENCH_ARCH must be x86_64 or aarch64" >&2; exit 2 ;;
esac
case "$vcpus" in
  1) memory="2g" ;;
  2) memory="4g" ;;
  4) memory="8g" ;;
  *) printf '%s\n' "FLEKTOR_BENCH_VCPUS must be 1, 2 or 4" >&2; exit 2 ;;
esac

docker info --format '{{.OSType}} {{.CgroupVersion}}' >/dev/null
daemon_info="$(docker info --format '{{.OSType}} {{.CgroupVersion}}')"
if [[ "$daemon_info" != "linux 2" ]]; then
  printf '%s\n' "PERF-10 requires a Linux Docker daemon with cgroup v2; got: $daemon_info" >&2
  exit 2
fi

mkdir -p "$(dirname "$output")"
output_directory="$(cd "$(dirname "$output")" && pwd)"
output_name="$(basename "$output")"
output="$output_directory/$output_name"
source "$repo_root/apps/benchmarks/scripts/scratch_registry.sh"
flektor_scratch_registry_init "$repo_root" "PERF-10"
flektor_scratch_install_exit_trap
flektor_scratch_register_report "$output" "PERF-10 Linux container benchmark report"
if [[ "${FLEKTOR_BENCH_SKIP_BUILD:-0}" != 1 ]]; then
  docker build --platform "$platform" -f "$repo_root/apps/benchmarks/Dockerfile.perf10" \
    --build-arg "FLEKTOR_SOURCE_COMMIT=$source_commit" \
    --build-arg "FLEKTOR_SOURCE_DIRTY=$source_dirty" \
    --build-arg "FLEKTOR_BENCH_FEATURES=$features" \
    -t "$image_tag" "$repo_root"
fi
if [[ "${FLEKTOR_BENCH_BUILD_ONLY:-0}" == 1 ]]; then
  exit 0
fi
image_digest="$(docker image inspect --format '{{.Id}}' "$image_tag")"

docker run --rm --platform "$platform" --cpus "$vcpus" --memory "$memory" \
  --mount "type=bind,src=$output_directory,dst=/results" \
  --env FLEKTOR_BENCH_LANE="$lane" \
  --env FLEKTOR_BENCH_NODES="$nodes" \
  --env FLEKTOR_BENCH_RESPONSE_BYTES="$response_bytes" \
  --env FLEKTOR_BENCH_RATE="$rate" \
  --env FLEKTOR_BENCH_CLIENTS="$clients" \
  --env FLEKTOR_BENCH_WARMUP="$warmup" \
  --env FLEKTOR_BENCH_SECONDS="$seconds" \
  --env FLEKTOR_BENCH_SEED="$seed" \
  --env FLEKTOR_BENCH_VCPUS="$vcpus" \
  --env FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST="$image_digest" \
  ${tuning_env[@]+"${tuning_env[@]}"} \
  "$image_tag" --output "/results/$output_name"

if [[ "${FLEKTOR_BENCH_PERF12_CPU_GUARD:-0}" == 1 ]]; then
  python3 "$repo_root/apps/benchmarks/scripts/check_perf12_cpu_guard.py" "$output"
fi
