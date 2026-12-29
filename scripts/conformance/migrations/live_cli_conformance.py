import json
import os
import subprocess
import sys


def run_cli(binary: str, endpoint: str, token: str, command: str, *arguments: str):
    result = subprocess.run(
        [
            binary,
            "execution",
            "migrate",
            command,
            *arguments,
            "--endpoint",
            endpoint,
            "--token",
            token,
            "--run-id",
            "run-0",
            "--output",
            "json",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    return result


def expect_error(result: subprocess.CompletedProcess[str], code: str) -> None:
    if result.returncode == 0 or code not in result.stderr:
        raise RuntimeError(f"expected {code}, got: {result.stderr.strip()}")


def main() -> None:
    endpoint = os.environ["FLEKTOR_MIGRATION_LIVE_GRPC_ENDPOINT"]
    token = os.environ["FLEKTOR_MIGRATION_LIVE_TOKEN"]
    binary = os.environ.get("FLEKTORCTL_BIN", "target/debug/flektorctl")
    execution_id = os.environ.get(
        "FLEKTOR_MIGRATION_LIVE_EXECUTION_ID", "migration-cli-apply"
    )
    plan_result = run_cli(
        binary,
        endpoint,
        token,
        "plan",
        "--execution-id",
        execution_id,
        "--target-version",
        "2.0.0",
    )
    plan_result.check_returncode()
    plan = json.loads(plan_result.stdout)["data"]
    command_id = os.environ.get(
        "FLEKTOR_MIGRATION_LIVE_COMMAND_ID", "migration-cli-live-apply-1"
    )
    apply_fields = [
        "--execution-id",
        execution_id,
        "--plan-digest",
        plan["planDigest"],
        "--plan-expires-at",
        plan["expiresAt"],
        "--expected-revision",
        str(plan["revision"]),
        "--command-id",
        command_id,
    ]
    apply_result = run_cli(
        binary,
        endpoint,
        token,
        "apply",
        "--target-version",
        "2.0.0",
        *apply_fields,
    )
    if apply_result.returncode == 0:
        raise RuntimeError("gRPC proxy did not drop the first successful Apply response")
    if command_id not in apply_result.stderr or "receipt" not in apply_result.stderr.lower():
        raise RuntimeError(
            f"uncertain Apply error omitted its command ID or receipt recovery: {apply_result.stderr.strip()}"
        )
    receipt_result = run_cli(
        binary,
        endpoint,
        token,
        "receipt",
        "--execution-id",
        execution_id,
        "--command-id",
        command_id,
    )
    receipt_result.check_returncode()
    recovered = json.loads(receipt_result.stdout)["data"]
    duplicate_result = run_cli(
        binary,
        endpoint,
        token,
        "apply",
        "--target-version",
        "2.0.0",
        *apply_fields,
    )
    duplicate_result.check_returncode()
    envelope = json.loads(duplicate_result.stdout)
    data = envelope["data"]
    duplicate = json.loads(duplicate_result.stdout)["data"]["receipt"]
    conflict = run_cli(
        binary,
        endpoint,
        token,
        "apply",
        "--target-version",
        "1.0.0",
        *apply_fields,
    )
    expect_error(conflict, "MIGRATION_COMMAND_CONFLICT")
    stale = run_cli(
        binary,
        endpoint,
        token,
        "apply",
        "--target-version",
        "2.0.0",
        "--execution-id",
        execution_id,
        "--plan-digest",
        plan["planDigest"],
        "--plan-expires-at",
        plan["expiresAt"],
        "--expected-revision",
        str(plan["revision"]),
        "--command-id",
        "migration-cli-stale-apply",
    )
    expect_error(stale, "MIGRATION_PLAN_STALE")
    if duplicate["duplicate"] is not True:
        raise RuntimeError("same command ID was not reported as a duplicate")
    if data.get("scope") is None or data.get("commandId") != command_id or data.get("receipt") is None:
        raise RuntimeError("Apply output omitted scope, command ID, or receipt")
    if data["receipt"].get("appliedRevision") != recovered.get("appliedRevision"):
        raise RuntimeError("Apply and receipt revisions do not match")
    if data.get("principalAvailable") is not False:
        raise RuntimeError("principal availability did not match the Host receipt")
    print(
        json.dumps(
            {
                "scope": data["scope"],
                "commandId": data["commandId"],
                "appliedRevision": data["receipt"].get("appliedRevision"),
                "principalAvailable": data["principalAvailable"],
                "duplicate": duplicate["duplicate"],
                "conflict": "MIGRATION_COMMAND_CONFLICT",
                "stale": "MIGRATION_PLAN_STALE",
            }
        )
    )


if __name__ == "__main__":
    try:
        main()
    except (KeyError, RuntimeError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        sys.exit(1)
