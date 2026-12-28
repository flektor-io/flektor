FLEKTOR_SCRATCH_REGISTRY_SCRIPT=""
FLEKTOR_SCRATCH_OWNER=""
FLEKTOR_SCRATCH_REGISTERED_PATHS=()

flektor_scratch_registry_init() {
  FLEKTOR_SCRATCH_REGISTRY_SCRIPT="$1/scripts/internal/scratch_registry.py"
  FLEKTOR_SCRATCH_OWNER="$2"
}

flektor_scratch_register_report() {
  local path="$1"
  local purpose="$2"
  python3 "$FLEKTOR_SCRATCH_REGISTRY_SCRIPT" register "$path" \
    --owner "$FLEKTOR_SCRATCH_OWNER" --purpose "$purpose" --kind report
  FLEKTOR_SCRATCH_REGISTERED_PATHS+=("$path")
}

flektor_scratch_finish_reports() {
  local exit_status="$1"
  local final_status="$exit_status"
  local path
  local outcome
  if ((exit_status == 0)); then
    outcome="--success"
  else
    outcome="--failure"
  fi
  for path in "${FLEKTOR_SCRATCH_REGISTERED_PATHS[@]}"; do
    if ! python3 "$FLEKTOR_SCRATCH_REGISTRY_SCRIPT" finish "$path" "$outcome"; then
      final_status=1
    fi
  done
  return "$final_status"
}

flektor_scratch_on_exit() {
  local exit_status=$?
  trap - EXIT
  if ((exit_status == 0)); then
    flektor_scratch_finish_reports 0 || exit_status=$?
  else
    flektor_scratch_finish_reports "$exit_status" || true
  fi
  exit "$exit_status"
}

flektor_scratch_install_exit_trap() {
  trap flektor_scratch_on_exit EXIT
}
