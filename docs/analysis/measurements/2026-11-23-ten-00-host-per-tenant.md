# TEN-00 WP7: Host-per-tenant measurement

- Status: measured locally; production sizing remains unverified.
- Repository head: `62cd803a11fd81f4c49e42799520512bb78a4b85`, dirty during measurement.
- Toolchain: `rustc 1.97.1`, target `aarch64-apple-darwin`, Cargo `dev` profile.
- Host: `target/debug/examples/ten00_wp7_measure`, built with default `graph` plus `postgres` and
  `secret-env` features. It started a managed Host for one organization using PostgreSQL durability
  in schema `ten00_wp7`, then remained idle. The local measurement helper was removed afterward.
- PostgreSQL: Docker Desktop 29.3.1, image `postgres:16-alpine`, server 16.15, one temporary
  database. TLS was disabled in the one-off measurement build because the local image had no
  server certificate; this changed no pool-size or Host concurrency setting.
- Machine: Apple Silicon Mac, Darwin 27.0.0, 48 GiB RAM. The exact model and CPU counts were not
  available through the process-inspection interface.
- Sampling: process RSS and threads were read with `ps` after 30 seconds idle and again after 60
  seconds idle. PostgreSQL sessions were counted by `application_name = 'flektor-host'` in
  `pg_stat_activity` at both points. Both samples matched.

| Idle interval | Host RSS | Host threads | PostgreSQL Host sessions |
| ---: | ---: | ---: | ---: |
| 30 seconds | 49,568 KiB | 19 | 3 |
| 60 seconds | 49,568 KiB | 19 | 3 |

Exact read commands:

```sh
ps -p <host-pid> -o pid=,rss=,comm=
ps -M -p <host-pid> | awk 'NR > 1 { n += 1 } END { print "threads=" n + 0 }'
docker exec <postgres-container> psql -U flektor -d flektor -Atc \
  "select current_setting('server_version'), count(*) filter (where application_name = 'flektor-host') from pg_stat_activity;"
```

The Host used the default pool limit of 32 connections, but had 3 PostgreSQL sessions at each idle
sample. The state distribution was not captured. The initial startup also opened 3; the pool did not
grow during the idle interval. The program reported a generic Host shutdown error when its timed
measurement ended, after both samples had completed. The error does not affect the observations,
but should be investigated separately.

The reference layout is one Host process and one tenant-specific PostgreSQL schema per organization
on a shared PostgreSQL instance. Budget approximately 50 MiB of idle RSS and 19 threads per Host
from this local debug-build observation, and 3 database sessions per Host at the idle sample for this
configuration.
These values are not a production capacity guarantee: repeat on a clean Linux release build with
the deployment's feature set and PostgreSQL TLS configuration before setting tenant limits.
