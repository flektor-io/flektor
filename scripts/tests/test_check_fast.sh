#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
check_script="$repository_root/scripts/check.sh"
temp_dir=$(mktemp -d "${TMPDIR:-/tmp}/flektor-check-fast.XXXXXX")
trap 'rm -rf "$temp_dir"' EXIT HUP INT TERM

fake_bin="$temp_dir/bin"
mkdir -p "$fake_bin"
actual_args="$temp_dir/actual-args"
expected_args="$temp_dir/expected-args"

cat > "$fake_bin/cargo" <<'EOF'
#!/usr/bin/env sh
printf '%s\n' "$@" > "$FAST_CHECK_ARGS"
EOF
chmod +x "$fake_bin/cargo"

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

assert_run() {
  FAST_CHECK_ARGS="$actual_args" PATH="$fake_bin:$PATH" "$check_script" fast "$@"
  if ! cmp -s "$expected_args" "$actual_args"; then
    cat "$actual_args" >&2
    fail "unexpected cargo arguments for: $*"
  fi
}

expect_failure() {
  if FAST_CHECK_ARGS="$actual_args" PATH="$fake_bin:$PATH" \
    "$check_script" fast "$@" >/dev/null 2>&1; then
    fail "expected fast check invocation to fail: $*"
  fi
}

cat > "$expected_args" <<'EOF'
check
-p
flektor-sdk
--lib
--locked
EOF
assert_run flektor-sdk

cat > "$expected_args" <<'EOF'
check
-p
flektor-sdk
--lib
--locked
--features
testing,kernel-bindings
EOF
assert_run flektor-sdk --features testing,kernel-bindings

cat > "$expected_args" <<'EOF'
check
-p
flektor-sdk
--lib
--locked
--no-default-features
--features
kernel-bindings
EOF
assert_run flektor-sdk --features kernel-bindings --no-default-features

cat > "$expected_args" <<'EOF'
check
-p
flektor-app-benchmarks
--bins
--locked
--no-default-features
--features
decision-workflow
EOF
assert_run flektor-app-benchmarks --features decision-workflow --no-default-features

expect_failure
expect_failure flektor-sdk --features
expect_failure flektor-sdk --features ''
expect_failure flektor-sdk --features testing --features kernel-bindings
expect_failure flektor-sdk --all-features

printf '%s\n' "check.sh fast argument checks passed."
