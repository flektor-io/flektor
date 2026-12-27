#!/usr/bin/env sh

# Every step appends one JSON line to $FLEKTOR_TIMINGS_FILE (default: target/timings.json under
# the working directory) so CI can publish a duration table. Set it to an empty value to disable.

timings_file() {
  printf '%s' "${FLEKTOR_TIMINGS_FILE-target/timings.json}"
}

reset_timings() {
  timing_target=$(timings_file)
  [ -n "$timing_target" ] || return 0
  mkdir -p "$(dirname -- "$timing_target")"
  : >"$timing_target"
}

record_timing() {
  timing_target=$(timings_file)
  [ -n "$timing_target" ] || return 0
  mkdir -p "$(dirname -- "$timing_target")"
  escaped_name=$(printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g')
  printf '{"step":"%s","status":"%s","seconds":%s}\n' "$escaped_name" "$2" "$3" >>"$timing_target"
}

run_step() {
  step_name=$1
  shift
  step_started=$(date +%s)
  printf '\n==> %s\n' "$step_name"
  if "$@"; then
    step_status=0
  else
    step_status=$?
  fi
  step_elapsed=$(($(date +%s) - step_started))
  if [ "$step_status" -eq 0 ]; then
    printf '<== %s passed in %ss\n' "$step_name" "$step_elapsed"
    record_timing "$step_name" passed "$step_elapsed"
  else
    printf '<== %s failed with status %s after %ss\n' "$step_name" "$step_status" "$step_elapsed" >&2
    record_timing "$step_name" failed "$step_elapsed"
  fi
  return "$step_status"
}
