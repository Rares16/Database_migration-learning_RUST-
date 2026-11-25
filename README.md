# Database Migration Manager

An HTTP service in Rust that manages versioned database schema migrations safely across environments. Developers and backend teams can register target databases, create ordered up/down migrations, preview changes with dry runs, apply pending migrations in order, detect checksum drift if an already-applied migration is edited, prevent concurrent runs with crash-tolerant locks, recover accurately from interrupted runs, and roll back the most recent migration.

- **Student:** Dodenciu Rares, group 1
- **Project:** Project 11 - Database Migration Manager
- **Language:** Rust (edition 2024)

## What it does

The service listens on port `8080` and exposes:

- **Common contract routes:** `GET /health`, `GET /version`, `GET /`, and `POST /reset` (plus `--version` / `-V` on the CLI).
- **Migration manager routes (Project 11):**
  - `POST /databases` — register a target database (`name`, `dsn`)
  - `POST /migrations` — create an ordered migration (`name`, `up`, `down`)
  - `GET /databases/{id}/status` — report applied/pending migrations, timestamps, checksums, and drift/recovery state
  - `POST /databases/{id}/apply` — apply pending migrations in order (supports `dry_run`)
  - `POST /databases/{id}/rollback` — undo the most recently applied migration

## How to run it

### With Docker

Run the published image from GitHub Container Registry:

```bash
docker run --rm -p 8080:8080 ghcr.io/rares16/database_migration-learning_rust-:latest
```

Or build and run locally from a fresh clone:

```bash
docker build -t atad-project .
docker run --rm -p 8080:8080 atad-project
```

### Without Docker (Rust / Cargo)

```bash
cargo test --all-targets
cargo run -- --version
cargo run
```

## What you should see

Running the CLI version flag prints a single line of JSON and exits `0`:

```text
$ cargo run -- --version
{"app":"atad-project","version":"0.1.0","commit":"unknown","built_at":"unknown"}
```

Starting the service (`cargo run` or `docker run ...`) prints:

```text
listening on 0.0.0.0:8080, commit unknown
```

Querying the health endpoint returns HTTP `200 OK`:

```text
$ curl -i http://localhost:8080/health
HTTP/1.1 200 OK
content-type: application/json
...

{"status":"ok","uptime_seconds":3}
```
