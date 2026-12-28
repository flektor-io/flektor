# Local PostgreSQL for the examples

Flektor always verifies the certificate of the database. This Compose file starts PostgreSQL on
`127.0.0.1:55432` with its own certificate authority, and writes it to `certs/ca.crt`. It is for
local experiments only.

From this directory:

```bash
docker compose up -d
```

In the terminal that runs an example:

```bash
export FLEKTOR_DATABASE_URL="postgres://postgres:flektor@localhost:55432/postgres?sslrootcert=$PWD/certs/ca.crt"
```

In PowerShell:

```powershell
$env:FLEKTOR_DATABASE_URL = "postgres://postgres:flektor@localhost:55432/postgres?sslrootcert=$($PWD.Path -replace '\\','/')/certs/ca.crt"
```

The Rust examples create their tables when they start. For TypeScript, create them once from the
repository root:

```bash
cargo run --locked -p flektor-app-cli --bin flektorctl -- \
  storage migrate postgres --connection-ref env:FLEKTOR_DATABASE_URL --schema flektor --module schedules
```

To remove the database and its data, run `docker compose down -v` in this directory.
