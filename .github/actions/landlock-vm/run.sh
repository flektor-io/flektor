#!/usr/bin/env bash
# Runs the kernel probe and the ignored sandbox tests in a disposable guest without network access.
set -euo pipefail

probe=$1
enforcement=$2
required_abi=${REQUIRED_LANDLOCK_ABI:?}
boot_timeout=${LANDLOCK_VM_BOOT_TIMEOUT:-300}
accelerator=${LANDLOCK_VM_ACCELERATOR:-kvm}
cpu=${LANDLOCK_VM_CPU:-host}
cache=${LANDLOCK_VM_CACHE:-$HOME/.cache/flektor-landlock-vm}

# shellcheck source=image.env
source "$(dirname "${BASH_SOURCE[0]}")/image.env"

work="$(mktemp -d)"
guest_pid=""
cleanup() {
  status=$?
  if [[ -n "$guest_pid" ]]; then
    kill "$guest_pid" 2>/dev/null || true
    wait "$guest_pid" 2>/dev/null || true
  fi
  if ((status != 0)) && [[ -f "$work/console.log" ]]; then
    echo "Last lines of the guest console:" >&2
    tail -n 40 "$work/console.log" >&2
  fi
  rm -rf "$work"
}
trap cleanup EXIT

mkdir -p "$cache"
image="$cache/$IMAGE_SHA256.qcow2"
if [[ ! -f "$image" ]]; then
  curl --proto '=https' --fail --silent --show-error --location --retry 5 --retry-all-errors \
    --output "$image.partial" "$IMAGE_URL"
  mv "$image.partial" "$image"
fi
if ! echo "$IMAGE_SHA256  $image" | sha256sum --check --quiet; then
  rm -f "$image"
  echo "The guest image does not match its pinned digest." >&2
  exit 1
fi

ssh-keygen -q -t ed25519 -N '' -f "$work/key"
cat > "$work/user-data" <<CLOUD
#cloud-config
users:
  - name: sandbox
    shell: /bin/bash
    sudo: ALL=(ALL) NOPASSWD:ALL
    ssh_authorized_keys: ["$(cat "$work/key.pub")"]
CLOUD
printf 'instance-id: landlock-vm\nlocal-hostname: landlock-vm\n' > "$work/meta-data"
cloud-localds "$work/seed.img" "$work/user-data" "$work/meta-data"
qemu-img create -q -f qcow2 -F qcow2 -b "$image" "$work/disk.qcow2" 20G

port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
qemu-system-x86_64 -machine "q35,accel=$accelerator" -cpu "$cpu" -smp 2 -m 3072 \
  -display none -serial "file:$work/console.log" -no-reboot \
  -drive "file=$work/disk.qcow2,if=virtio,format=qcow2" \
  -drive "file=$work/seed.img,if=virtio,format=raw,readonly=on" \
  -netdev "user,id=net,restrict=on,hostfwd=tcp:127.0.0.1:$port-:22" -device virtio-net-pci,netdev=net &
guest_pid=$!

options=(-i "$work/key" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no
  -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
guest() { ssh "${options[@]}" -p "$port" sandbox@127.0.0.1 "$@"; }

deadline=$((SECONDS + boot_timeout))
until guest true 2>/dev/null; do
  if ! kill -0 "$guest_pid" 2>/dev/null; then
    echo "The guest stopped before it accepted a connection." >&2
    exit 1
  fi
  if ((SECONDS >= deadline)); then
    echo "The guest did not accept a connection in $boot_timeout seconds." >&2
    exit 1
  fi
  sleep 2
done

scp -q "${options[@]}" -P "$port" "$probe" sandbox@127.0.0.1:probe
scp -q "${options[@]}" -P "$port" "$enforcement" sandbox@127.0.0.1:enforcement

# The delegation is the one of .github/actions/delegate-cgroups.
guest bash -s <<'GUEST' | tee "$work/result.txt"
set -euo pipefail
uname -rm
root=/sys/fs/cgroup
sudo sh -c "echo '+cpu +memory +pids' > $root/cgroup.subtree_control"
sudo mkdir -p $root/flektor
sudo sh -c "echo '+cpu +memory +pids' > $root/flektor/cgroup.subtree_control"
sudo chown -R "$(id -u):$(id -g)" $root/flektor
sudo chown "$(id -u):$(id -g)" $root/cgroup.procs
export FLEKTOR_PLUGIN_CGROUP_ROOT=$root/flektor
# The restricted network has no default route, and a test needs one to find its own address.
sudo ip route replace default via 10.0.2.2
# The shell reads this script from its standard input, so the tests must not consume it.
./probe --nocapture < /dev/null
./enforcement --ignored < /dev/null
GUEST

abi="$(sed -nE 's/.*Landlock ABI: ([0-9]+)$/\1/p' "$work/result.txt" | head -n 1)"
if [[ -z "$abi" ]] || ((abi < required_abi)); then
  echo "The guest kernel reports Landlock ABI ${abi:-none}, and $required_abi is required." >&2
  exit 1
fi
passed="$(sed -nE 's/^test result: ok\. ([0-9]+) passed.*/\1/p' "$work/result.txt" | tail -n 1)"
if [[ -z "$passed" ]] || ((passed == 0)); then
  echo "The guest did not run any sandbox enforcement test." >&2
  exit 1
fi
