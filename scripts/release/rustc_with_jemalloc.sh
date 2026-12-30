#!/bin/sh
set -eu

# The musl allocator slows rustc down in Alpine. The compiled output does not depend on the allocator.
allocator=/usr/lib/libjemalloc.so.2
if [ ! -f "$allocator" ]; then
  echo "jemalloc is not installed: $allocator" >&2
  exit 2
fi
LD_PRELOAD="$allocator" exec "$@"
