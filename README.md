# Database Migration Manager

An HTTP service in Rust that manages versioned database schema migrations safely across environments. Developers and backend teams can register target databases, create ordered up/down migrations, preview changes with dry runs, apply pending migrations in order, detect checksum drift if an already-applied migration is edited, prevent concurrent runs with crash-tolerant locks (`W = 30s`), recover accurately from interrupted runs by inspecting PostgreSQL schema state, and roll back the most recent migration.

- **Student:** Dodenciu Rares, group 1
- **Project:** Project 11 - Database Migration Manager
- **Language:** Rust (edition 2024)

## What it does

The service listens on port `8080` and exposes:

- **Common contract routes:** `GET /health`, `GET /version`, `GET /`, and `POST /reset` (plus `--version` / `-V` on the CLI).
- **Migration manager routes (Project 11):**
  - `POST /databases` — register a target PostgreSQL database (`name`, `dsn`)
  - `POST /migrations` — create an ordered migration (`name`, `up`, `down`) with a stable ordering key and SHA-256 checksum
  - `PUT /migrations/{id}` — update an existing migration (`up`, `down`, optional `name`) and recompute its checksum
  - `GET /databases/{id}/status` — report applied/pending migrations, timestamps, checksums, drift, and interrupted-run inspection
  - `POST /databases/{id}/apply` — apply pending migrations in order (`dry_run` supported; refuses with `409` on drift or active lock)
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

### Testing End-to-End with PostgreSQL in Docker

```bash
docker network create atad-net
docker run -d --rm --name db --network atad-net -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=dev postgres:17
docker run --rm -p 8080:8080 --network atad-net ghcr.io/rares16/database_migration-learning_rust-:latest
```

Then register the database, create a migration, apply it, edit it, and check drift:

```bash
curl -i -H "Content-Type: application/json" -d '{"name":"dev","dsn":"postgres://postgres:postgres@db:5432/dev?sslmode=disable"}' http://localhost:8080/databases
curl -i -H "Content-Type: application/json" -d '{"name":"create_users","up":"CREATE TABLE users (id int primary key);","down":"DROP TABLE users;"}' http://localhost:8080/migrations
curl -i -H "Content-Type: application/json" -d '{"dry_run":false}' http://localhost:8080/databases/1/apply
curl -i -X PUT -H "Content-Type: application/json" -d '{"up":"CREATE TABLE users (id int primary key, email text);","down":"DROP TABLE users;"}' http://localhost:8080/migrations/1
curl -i http://localhost:8080/databases/1/status
curl -i -H "Content-Type: application/json" -d '{"dry_run":false}' http://localhost:8080/databases/1/apply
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
