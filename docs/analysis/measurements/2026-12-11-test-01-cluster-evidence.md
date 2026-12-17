# TEST-01 cluster evidence (2026-12-11)

## Environment

- Base commit: `754266cf575f9a87aa54d84fea641990bbb5b4bc`; candidate working tree was dirty because
  `apps/tests/cluster-tests/Cargo.toml` enabled the Host and SQLx PostgreSQL features required by
  the fixture. A pre-existing `.DS_Store` change was not part of the run or commit.
- Execution host: a Linux aarch64 container in Docker Desktop on macOS, not a dedicated Linux
  machine. Docker Engine 29.3.1 reported 18 logical CPUs and 8,214,757,376 bytes of memory; the
  container kernel was `Linux 6.12.76-linuxkit`.
- Runner image: locally built from `jb-devcontainer-flektor_development:latest`
  (`sha256:dee46d13a19f6030d5ea22ced6a2e81f8edd6e67682d1971eb6c79ca2125db8e`) with `libsasl2-dev`
  and `cmake` installed; image ID
  `sha256:cc18fdca2f6ee6eb8c6fdabaf28346a9e500883535d34357058c8a9e1d266c8d`.
- Toolchain: `rustc 1.95.0 (59807616e 2026-04-14)`,
  `aarch64-unknown-linux-gnu`, LLVM 22.1.2.
- Testcontainers images: PostgreSQL `postgres:11-alpine`
  (`sha256:ea50b9fd617b66c9135816a4536cf6e0697d4eea7014a7194479c95f6edd5ef9`), Redis `redis:7.4`
  (`sha256:4fa24486b8bcca8eec45ee0eb166edc674795e53a2b53d1a9ef263eecebaac85`), Kafka
  `apache/kafka-native:3.8.0`
  (`sha256:8c671522f7f84d0fd20b1482a1d41fa4544eff02b4027673116d4fa74a508106`), and Ryuk
  `testcontainers/ryuk:0.14.0`
  (`sha256:7c1a8a9a47c780ed0f983770a662f80deb115d95cce3e2daa3d12115b8cd28f0`).
- The runner mounted the repository at `/workspace`, Docker Desktop's socket at
  `/var/run/docker.sock`, the local Cargo registry read-only, and an isolated Cargo target volume.
  It used `CARGO_NET_OFFLINE=true`, `DOCKER_HOST=unix:///var/run/docker.sock`, and
  `TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal`.

## Package build and ordinary cluster suite

The manifest feature correction was needed because the cluster test fixture imports the Host and
SQLx PostgreSQL APIs. Package compilation on the macOS host passed:

```sh
cargo check -p flektor-app-benchmarks-cluster-tests --locked
```

The exact Linux runner invocation was:

```sh
docker run --rm --platform linux/arm64 -v /Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor:/workspace -v /Users/dylanbarbona/.docker/run/docker.sock:/var/run/docker.sock -v /Users/dylanbarbona/.cargo/registry:/usr/local/cargo/registry:ro -v flektor-test01-linux-target:/linux-target -w /workspace -e CARGO_TARGET_DIR=/linux-target -e CARGO_NET_OFFLINE=true -e DOCKER_HOST=unix:///var/run/docker.sock -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal flektor-test01-linux:rust195 rustup run 1.95.0 cargo test -p flektor-app-benchmarks-cluster-tests --test cluster_harness --locked -- --test-threads=1
```

Result: **17 passed, 3 failed, 3 ignored; 23 tests total; 117.20 seconds**. The failures were:

- `draining_host_a_leaves_confirmed_work_for_host_b`: the durable execution did not complete
  before the harness timeout.
- `kafka_partition_recovers_confirmed_outbox_work_on_the_other_host`: the confirmed outbox job
  was not published and consumed by Host B before the harness timeout.
- `restarting_kafka_recovers_committed_outbox_work_without_duplicate_commit`: the Kafka fixture
  listener port was unavailable during broker restart.

The run includes passing PostgreSQL restart, Redis restart, PostgreSQL membership clock-skew, and
durable timer transfer scenarios. The failures are recorded as observed; no retry was made.

## Ignored campaign results

Each campaign ran once. Reports were written under `/private/tmp/flektor-test01` and are not checked
in; the outcomes below were taken from those reports and the test process results.

1. `capacity_campaign_compares_single_and_multi_host_curves` used one operation for each of 1, 2,
   and 3 Hosts and duration table checksum
   `f5beb03b21d9dca9cd7a3adcdf4199a54f95700d0b2d82409d191e2b561b63ef`. It wrote the report, then
   failed its assertion that timer node-claim reclaims equal zero: the report recorded one reclaim
   at each Host count. The run is not a capacity result.

   Test result: **0 passed, 1 failed, 22 filtered out**.

   ```sh
   docker run --rm --platform linux/arm64 -v /Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor:/workspace -v /Users/dylanbarbona/.docker/run/docker.sock:/var/run/docker.sock -v /Users/dylanbarbona/.cargo/registry:/usr/local/cargo/registry:ro -v flektor-test01-linux-target:/linux-target -v /private/tmp/flektor-test01:/test-data -w /workspace -e CARGO_TARGET_DIR=/linux-target -e CARGO_NET_OFFLINE=true -e DOCKER_HOST=unix:///var/run/docker.sock -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal -e FLEKTOR_CAPACITY_HOSTS=1,2,3 -e FLEKTOR_CAPACITY_OPERATIONS=1 -e FLEKTOR_CAPACITY_RUN_ID=cap01-wp2-20261211 -e FLEKTOR_CAPACITY_DURATION_TABLE=/test-data/capacity-duration.json -e FLEKTOR_CAPACITY_REPORT=/test-data/capacity-report.json flektor-test01-linux:rust195 rustup run 1.95.0 cargo test -p flektor-app-benchmarks-cluster-tests --test cluster_harness --locked capacity_campaign_compares_single_and_multi_host_curves -- --ignored --exact --nocapture
   ```

2. `open_load_capacity_matrix_compares_single_and_multi_host_curves` passed **1 test** with
   `FLEKTOR_CAPACITY_MATRIX_SMOKE=true`, a 1-second window, rate 1/s, one Host, and one timer
   profile. It admitted and completed one execution with no generator failures. The report marks
   `acceptance=false`, `campaignEvidenceComplete=false`, and
   `campaignStatus=incomplete_measurement_evidence`: one queue sample is below its 100-sample
   representative minimum. This is a smoke only, not a capacity result.

   ```sh
   docker run --rm --platform linux/arm64 -v /Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor:/workspace -v /Users/dylanbarbona/.docker/run/docker.sock:/var/run/docker.sock -v /Users/dylanbarbona/.cargo/registry:/usr/local/cargo/registry:ro -v flektor-test01-linux-target:/linux-target -v /private/tmp/flektor-test01:/test-data -w /workspace -e CARGO_TARGET_DIR=/linux-target -e CARGO_NET_OFFLINE=true -e DOCKER_HOST=unix:///var/run/docker.sock -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal -e FLEKTOR_CAPACITY_MATRIX_RUN_ID=test01-matrix-20261211 -e FLEKTOR_CAPACITY_MATRIX_TABLE_DIRECTORY=/test-data/matrix -e FLEKTOR_CAPACITY_MATRIX_REPORT=/test-data/matrix-report.json -e FLEKTOR_CAPACITY_MATRIX_WINDOW_SECONDS=1 -e FLEKTOR_CAPACITY_MATRIX_RATE=1 -e FLEKTOR_CAPACITY_MATRIX_SMOKE=true flektor-test01-linux:rust195 rustup run 1.95.0 cargo test -p flektor-app-benchmarks-cluster-tests --test cluster_harness --locked open_load_capacity_matrix_compares_single_and_multi_host_curves -- --ignored --exact --nocapture
   ```

3. `durable_cluster_soak_recovers_workers_and_dependencies` passed **1 test** in 124.37 seconds;
   the report records 121 seconds of soak, three admitted and terminal executions, zero expired or
   orphan claims, and injected Host restart during timer, PostgreSQL restart, and Kafka restart
   faults. Redis was present in the topology but was not restarted in this 2-minute smoke. The
   configured 180-second queue-latency bound is a test guardrail, not a product SLO.

   ```sh
   docker run --rm --platform linux/arm64 -v /Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor:/workspace -v /Users/dylanbarbona/.docker/run/docker.sock:/var/run/docker.sock -v /Users/dylanbarbona/.cargo/registry:/usr/local/cargo/registry:ro -v flektor-test01-linux-target:/linux-target -v /private/tmp/flektor-test01:/test-data -w /workspace -e CARGO_TARGET_DIR=/linux-target -e CARGO_NET_OFFLINE=true -e DOCKER_HOST=unix:///var/run/docker.sock -e TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal -e FLEKTOR_CAPACITY_SOAK_MINUTES=2 -e FLEKTOR_CAPACITY_SOAK_FAULT_INTERVAL_SECONDS=30 -e FLEKTOR_CAPACITY_SOAK_RUN_ID=test01-soak-20261211 -e FLEKTOR_CAPACITY_SOAK_REPORT=/test-data/soak-report.json flektor-test01-linux:rust195 rustup run 1.95.0 cargo test -p flektor-app-benchmarks-cluster-tests --test cluster_harness --locked durable_cluster_soak_recovers_workers_and_dependencies -- --ignored --exact --nocapture
   ```

All campaigns used the containerized Linux runner above and `--locked -- --ignored --exact
--nocapture`. Their run IDs were `cap01-wp2-20261211`, `test01-matrix-20261211`, and
`test01-soak-20261211`. The one-second open-load profile used a seeded 100-value timer table with
checksum `01e5feea3fd740f84afcb8b0817b4dee68b0960b5616c5201cdaf8ce9d338b25`; the comparison used a
one-value timer table. The smoke reports are candidate-only and `workingTreeDirty=true`.

## Conclusion

The run records evidence for selected membership, storage recovery, timer transfer, and short-soak
fault scenarios. It does not show every cluster scenario passing, a dedicated Linux machine, a
representative open-load sample, a long-duration soak, network partition recovery, or a deployment
capacity. Exact-SHA CI and a dedicated Linux-host run remain pending.
