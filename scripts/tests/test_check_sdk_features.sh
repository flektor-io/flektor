#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
check_script="$repository_root/scripts/internal/check_sdk_features.sh"
temp_dir=$(mktemp -d "${TMPDIR:-/tmp}/flektor-sdk-features.XXXXXX")
trap 'rm -rf "$temp_dir"' EXIT HUP INT TERM

fake_bin="$temp_dir/bin"
mkdir -p "$fake_bin"
cargo_log="$temp_dir/cargo-args"

cat > "$fake_bin/cargo" <<'EOF'
#!/usr/bin/env sh
printf '%s\n' "$*" >> "$FLEKTOR_CARGO_LOG"
if [ "${FLEKTOR_CARGO_FAIL_ON:-}" = "$*" ]; then
  exit 7
fi
case "$*" in
  tree*)
    case "$*" in
      *--invert\ flektor-contracts*)
        case "$*" in
          *--features\ protocol,egress*)
            printf '%s\n' 'flektor-contracts feature "http-egress"' 'flektor-host feature "egress"'
            ;;
        esac
        ;;
      *--features\ authoring*)
        printf '%s\n' 'flektor-sdk [authoring]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []'
        ;;
      *--features\ kernel-bindings*)
        printf '%s\n' 'flektor-sdk [kernel-bindings]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []'
        ;;
      *--features\ kernel*)
        printf '%s\n' 'flektor-sdk [kernel]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []'
        ;;
      *-p\ flektor-app-loopback*)
        printf '%s\n' 'flektor-app-loopback [runtime]' 'flektor-sdk [runtime]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [code,plugin-manager,postgres]' 'sqlx-core []' 'sqlx-postgres []'
        ;;
      *--features\ postgres*)
        printf '%s\n' 'flektor-sdk [postgres]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [plugin-manager,postgres]' 'sysinfo []' 'sqlx-core []' 'sqlx-postgres []'
        ;;
      *--features\ code*)
        printf '%s\n' 'flektor-sdk [code]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [code,plugin-manager]' 'sysinfo []'
        ;;
      *--features\ runtime*)
        printf '%s\n' 'flektor-sdk [runtime]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [plugin-manager]' 'sysinfo []'
        ;;
      *--features\ server*)
        printf '%s\n' 'flektor-sdk [server]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [plugin-manager]' 'sysinfo []'
        ;;
      *--features\ plugins*)
        printf '%s\n' 'flektor-sdk [plugins]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [plugin-manager]' 'sysinfo []'
        ;;
      *--features\ testing*)
        printf '%s\n' 'flektor-sdk [testing]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host [plugin-manager,testing]' 'sysinfo []'
        ;;
      *--features\ client*) printf '%s\n' 'flektor-sdk [client]' 'flektor-contracts []' 'flektor-core []' 'flektor-plugin-sdk []' 'flektor-runtime []' 'flektor-host []' ;;
      *)
        printf '%s\n' 'flektor-sdk []' 'flektor-plugin-sdk []'
        ;;
    esac
    ;;
esac
EOF
chmod +x "$fake_bin/cargo"

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

run_matrix() {
  : > "$cargo_log"
  FLEKTOR_CARGO_LOG="$cargo_log" PATH="$fake_bin:$PATH" "$check_script" "$@" >/dev/null
}

run_matrix
full_count=$(wc -l < "$cargo_log" | tr -d ' ')
[ "$full_count" -eq 22 ] || fail "expected 22 Cargo commands, got $full_count"
grep -Fqx 'hack check -p flektor-sdk --each-feature --exclude-features default --exclude-no-default-features --exclude-all-features --locked' "$cargo_log" \
  || fail "cargo-hack should check every feature exactly once"
if grep -Fq 'check -p flektor-sdk --no-default-features --features ' "$cargo_log"; then
  fail "the handwritten per-feature Cargo loop should be removed"
fi
grep -Fqx 'check -p flektor-app-loopback --no-default-features --features runtime --locked' "$cargo_log" \
  || fail "native runtime feature should run exactly once"

run_matrix --skip-no-default
composed_count=$(wc -l < "$cargo_log" | tr -d ' ')
[ "$composed_count" -eq 21 ] || fail "expected 21 Cargo commands when stable ran first, got $composed_count"
if grep -Fqx 'check -p flektor-sdk --no-default-features --locked' "$cargo_log"; then
  fail "no-default-features check should be omitted when requested"
fi

run_matrix --skip-no-default --profiles-only
profile_count=$(wc -l < "$cargo_log" | tr -d ' ')
[ "$profile_count" -eq "$((composed_count - 1))" ] || fail "product profiles should omit only cargo-hack"
grep -Fq 'authoring_profile_parity' "$cargo_log" || fail "product profiles must retain parity tests"

if FLEKTOR_CARGO_LOG="$cargo_log" PATH="$fake_bin:$PATH" "$check_script" --unknown >/dev/null 2>&1; then
  fail "unknown options should fail"
fi

: > "$cargo_log"
failure_log="$temp_dir/failure-output"
if FLEKTOR_CARGO_LOG="$cargo_log" \
  FLEKTOR_CARGO_FAIL_ON='hack check -p flektor-sdk --each-feature --exclude-features default --exclude-no-default-features --exclude-all-features --locked' \
  PATH="$fake_bin:$PATH" "$check_script" >/dev/null 2>"$failure_log"; then
  fail "a failed cargo-hack matrix should fail the feature checks"
fi
failure_count=$(wc -l < "$cargo_log" | tr -d ' ')
[ "$failure_count" -lt "$full_count" ] || fail "matrix should stop after cargo-hack fails"
grep -Fq 'SDK feature matrix failed with status 7 after ' "$failure_log" \
  || fail "failed cargo-hack timing should preserve and report the command status"

printf '%s\n' "check_sdk_features argument and duplicate-check tests passed."
