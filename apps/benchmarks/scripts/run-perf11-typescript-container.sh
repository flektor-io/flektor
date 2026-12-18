#!/usr/bin/env bash
set -euo pipefail

repo_root="$(git rev-parse --show-toplevel)"
architecture="${FLEKTOR_BENCH_ARCH:-$(uname -m)}"
vcpus="${FLEKTOR_BENCH_VCPUS:-2}"
samples="${FLEKTOR_BENCH_SAMPLES:-256}"
warmup_executions="${FLEKTOR_BENCH_WARMUP_EXECUTIONS:-8}"
output_directory="${FLEKTOR_BENCH_OUTPUT_DIR:-$repo_root/target/profiling/perf11}"
image_tag="flektor-perf11-typescript:${architecture}-local"
source_commit="$(git -C "$repo_root" rev-parse HEAD)"
source_status="$(git -C "$repo_root" status --porcelain)"
if [[ -n "$source_status" ]]; then source_dirty="true"; else source_dirty="false"; fi
source_tree_digest="$("$repo_root/scripts/check.sh" evidence | python3 -c 'import json,sys; value=sys.stdin.read(); start=value.index("{"); end=value.index("\n}", start) + 2; print(json.loads(value[start:end])["tree_digest"])')"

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
  printf '%s\n' "PERF-11 requires a Linux Docker daemon with cgroup v2; got: $daemon_info" >&2
  exit 2
fi

mkdir -p "$output_directory"
output_directory="$(cd "$output_directory" && pwd)"
source "$repo_root/apps/benchmarks/scripts/scratch_registry.sh"
flektor_scratch_registry_init "$repo_root" "PERF-11"
flektor_scratch_install_exit_trap
for isolation in in_process process; do
  for lane in b42 b43; do
    flektor_scratch_register_report "$output_directory/${lane}-${isolation}-${architecture}-${vcpus}vcpu.json" \
      "PERF-11 TypeScript container benchmark report"
    flektor_scratch_register_report "$output_directory/${lane}-${isolation}-${architecture}-${vcpus}vcpu.trace.jsonl" \
      "PERF-11 TypeScript container benchmark trace"
    flektor_scratch_register_report "$output_directory/${lane}-${isolation}-${architecture}-${vcpus}vcpu-attribution.json" \
      "PERF-11 TypeScript container attribution report"
    flektor_scratch_register_report "$output_directory/${lane}-${isolation}-${architecture}-${vcpus}vcpu-attribution.trace.jsonl" \
      "PERF-11 TypeScript container attribution trace"
  done
done
flektor_scratch_register_report \
  "$output_directory/b42-rust-in-process-${architecture}-${vcpus}vcpu.json" \
  "PERF-11 Rust in-process benchmark report"
docker build --platform "$platform" -f "$repo_root/apps/benchmarks/Dockerfile.perf11-typescript" \
  --build-arg "FLEKTOR_SOURCE_COMMIT=$source_commit" \
  -t "$image_tag" "$repo_root"
image_digest="$(docker image inspect --format '{{.Id}}' "$image_tag")"
# cargo clean may remove a target/ output directory while Docker builds the image.
mkdir -p "$output_directory"

for isolation in in_process process; do
  for lane in b42 b43; do
    output_name="${lane}-${isolation}-${architecture}-${vcpus}vcpu.json"
    trace_name="${lane}-${isolation}-${architecture}-${vcpus}vcpu.trace.jsonl"
    docker run --rm --platform "$platform" --cpus "$vcpus" --memory "$memory" \
      --env FLEKTOR_BENCH_LANE="$lane" \
      --env FLEKTOR_BENCH_ISOLATION="$isolation" \
      --env FLEKTOR_BENCH_SAMPLES="$samples" \
      --env FLEKTOR_BENCH_WARMUP_EXECUTIONS="$warmup_executions" \
      --env FLEKTOR_BENCH_SOURCE_COMMIT="$source_commit" \
      --env FLEKTOR_BENCH_SOURCE_TREE_DIGEST="$source_tree_digest" \
      --env FLEKTOR_BENCH_SOURCE_DIRTY="$source_dirty" \
      --env FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST="$image_digest" \
      "$image_tag" > "$output_directory/$output_name" 2> "$output_directory/$trace_name"
  done
done

docker run --rm --platform "$platform" --cpus "$vcpus" --memory "$memory" \
  --env FLEKTOR_BENCH_LANE=public_execution_concurrent \
  --env FLEKTOR_BENCH_WARMUP=1 \
  --env FLEKTOR_BENCH_ITERATIONS=20 \
  --env FLEKTOR_BENCH_SOURCE_COMMIT="$source_commit" \
  --env FLEKTOR_BENCH_SOURCE_TREE_DIGEST="$source_tree_digest" \
  --env FLEKTOR_BENCH_SOURCE_DIRTY="$source_dirty" \
  --env FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST="$image_digest" \
  "$image_tag" /usr/local/bin/perf11-rust-benchmark --output /dev/stdout \
  > "$output_directory/b42-rust-in-process-${architecture}-${vcpus}vcpu.json"

for isolation in in_process process; do
  for lane in b42 b43; do
    output_name="${lane}-${isolation}-${architecture}-${vcpus}vcpu-attribution.json"
    trace_name="${lane}-${isolation}-${architecture}-${vcpus}vcpu-attribution.trace.jsonl"
    docker run --rm --platform "$platform" --cpus "$vcpus" --memory "$memory" \
      --env FLEKTOR_BENCH_LANE="$lane" \
      --env FLEKTOR_BENCH_ISOLATION="$isolation" \
      --env FLEKTOR_BENCH_SAMPLES=1 \
      --env FLEKTOR_BENCH_WARMUP_EXECUTIONS=1 \
      --env FLEKTOR_BENCH_ATTRIBUTION=1 \
      --env FLEKTOR_BENCH_SOURCE_COMMIT="$source_commit" \
      --env FLEKTOR_BENCH_SOURCE_TREE_DIGEST="$source_tree_digest" \
      --env FLEKTOR_BENCH_SOURCE_DIRTY="$source_dirty" \
      --env FLEKTOR_BENCH_CONTAINER_IMAGE_DIGEST="$image_digest" \
      "$image_tag" > "$output_directory/$output_name" \
      2> "$output_directory/$trace_name"
  done
done

printf 'PERF-11 benchmark artifacts: %s\n' "$output_directory"
