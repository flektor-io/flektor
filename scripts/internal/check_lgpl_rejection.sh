#!/usr/bin/env sh

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repository_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)
temporary_root=$(mktemp -d)
trap 'rm -rf "$temporary_root"' EXIT HUP INT TERM

mkdir -p "$temporary_root/consumer/src" "$temporary_root/only-lgpl/src"
cat > "$temporary_root/consumer/Cargo.toml" <<EOF
[package]
name = "license-policy-fixture"
version = "0.1.0"
edition = "2024"

[dependencies]
only-lgpl = { path = "../only-lgpl" }
EOF
cat > "$temporary_root/consumer/src/lib.rs" <<'EOF'
pub fn fixture() -> bool {
    only_lgpl::fixture()
}
EOF
cat > "$temporary_root/only-lgpl/Cargo.toml" <<'EOF'
[package]
name = "only-lgpl"
version = "0.1.0"
edition = "2024"
license = "LGPL-2.1-or-later"
EOF
cat > "$temporary_root/only-lgpl/src/lib.rs" <<'EOF'
pub fn fixture() -> bool {
    true
}
EOF

cargo generate-lockfile --manifest-path "$temporary_root/consumer/Cargo.toml" --offline
if cargo deny \
    --manifest-path "$temporary_root/consumer/Cargo.toml" \
    --config "$repository_root/deny.toml" \
    --offline \
    --locked \
    check licenses >"$temporary_root/output.log" 2>&1; then
  cat "$temporary_root/output.log"
  printf '%s\n' "cargo-deny accepted a dependency licensed only under LGPL-2.1-or-later" >&2
  exit 1
fi
if ! grep -q 'LGPL-2.1-or-later' "$temporary_root/output.log"; then
  cat "$temporary_root/output.log" >&2
  printf '%s\n' "cargo-deny failed for a reason other than the injected LGPL license" >&2
  exit 1
fi

printf '%s\n' "cargo-deny rejected the only-LGPL fixture as required."
