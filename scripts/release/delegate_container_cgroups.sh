#!/usr/bin/env bash
# Source this as root in a privileged container with a private cgroup namespace.
root=/sys/fs/cgroup
mkdir -p "$root/init" "$root/flektor"
# A cgroup with processes cannot enable controllers for its children.
for pid in $(cat "$root/cgroup.procs"); do
  echo "$pid" > "$root/init/cgroup.procs" 2>/dev/null || true
done
echo "+cpu +memory +pids" > "$root/cgroup.subtree_control"
echo "+cpu +memory +pids" > "$root/flektor/cgroup.subtree_control"
export FLEKTOR_PLUGIN_CGROUP_ROOT="$root/flektor"
