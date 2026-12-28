#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
cd "$repository_root"

required_version="27.1.0"
if ! command -v cargo-mutants >/dev/null 2>&1; then
  printf '%s\n' "cargo-mutants $required_version is required. Install it with:" >&2
  printf '%s\n' "  cargo install cargo-mutants --version $required_version --locked" >&2
  exit 1
fi
installed_version=$(cargo mutants --version | awk '{print $2}')
if [ "$installed_version" != "$required_version" ]; then
  printf '%s\n' "cargo-mutants $required_version is required; found $installed_version." >&2
  exit 1
fi

output_dir=${FLEKTOR_MUTANTS_OUTPUT:-target/mutants}
files=${FLEKTOR_MUTANTS_FILES:-state/keys.rs state/pins.rs state/snapshot/retention.rs state/kv/patch.rs state/incident.rs application/plan/readiness.rs}
mkdir -p "$output_dir"

domain_files=
application_files=
for file in $files; do
  case "$file" in
    application/*)
      application_files="${application_files:+$application_files }${file#application/}"
      ;;
    *)
      domain_files="${domain_files:+$domain_files }$file"
      ;;
  esac
done

if [ -n "$domain_files" ]; then
  domain_output="$output_dir/domain"
  rm -rf "$domain_output/mutants.out"
  set --
  for file in $domain_files; do
    set -- "$@" --file "**/host-api/src/domain/$file"
  done

  # cargo-mutants exits non-zero when mutants survive; the comparison below decides the outcome.
  # shellcheck disable=SC2086
  cargo mutants \
    --package flektor-contracts \
    --jobs 1 \
    "$@" \
    --test-tool cargo \
    --cargo-arg=--lib \
    --output "$domain_output" \
    -- state:: || true

  python3 "$script_dir/mutants_report.py" \
    --missed "$domain_output/mutants.out/missed.txt" \
    --outcomes "$domain_output/mutants.out/outcomes.json" \
    --accepted "$repository_root/scripts/config/mutants-accepted.json"
fi

if [ -n "$application_files" ]; then
  application_output="$output_dir/application"
  rm -rf "$application_output/mutants.out"
  set --
  for file in $application_files; do
    set -- "$@" --file "**/core/src/application/$file"
  done

  # shellcheck disable=SC2086
  cargo mutants \
    --package flektor-core \
    --jobs 1 \
    "$@" \
    --test-tool cargo \
    --cargo-arg=--lib \
    --output "$application_output" \
    -- plan:: || true

  python3 "$script_dir/mutants_report.py" \
    --missed "$application_output/mutants.out/missed.txt" \
    --outcomes "$application_output/mutants.out/outcomes.json" \
    --accepted "$repository_root/scripts/config/mutants-accepted.json"
fi
