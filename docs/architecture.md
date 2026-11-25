# Architecture Note — Database Migration Manager (Project 11)

## The shape

The service is a single Rust binary built with `axum` and `tokio` listening on `0.0.0.0:8080`. Currently `src/main.rs` wires the four common contract routes (`/health`, `/version`, `/`, `/reset`) and `src/version.rs` provides compile-time build metadata. As the migration manager is implemented, the codebase will split into focused modules:

- `main.rs` — CLI `--version` check, `axum::Router`, server startup, and graceful shutdown.
- `state.rs` — shared application state (`databases`, `migrations`, ID counters) passed to handlers.
- `error.rs` — unified `AppError` type mapping failures to `{ "error": "<code>", "message": "<explanation>" }` with `400`, `404`, `409`, or `422`.
- `migration.rs` — ordering key generation, SHA-256 checksums, and drift detection.
- `runner.rs` — PostgreSQL execution, lease locking (`W = 30s`), dry-run planning, rollback, and crash-state inspection.

**Request flow:** An incoming HTTP request enters the Axum `Router`, which matches the method and path (extracting any `{id}` parameter and JSON body). The handler reads or updates shared state, optionally connects to the target database via the async Postgres client to inspect metadata or execute SQL, and returns a status code plus JSON response.

## The data

Data lives in two places:

1. **In-memory service state (`Arc<Mutex<AppState>>`):**
   - Registered target databases (`id`, `name`, `dsn`) and migration definitions (`id`, `ordering_key`, `name`, `up`, `down`, `checksum`), with integer IDs starting at `1`.
   - Held in memory while the service runs and cleared (with IDs reset to `1`) on `POST /reset`. It does not survive a service restart.
2. **Inside each target PostgreSQL database:**
   - The user schema objects created/dropped by migrations, plus two small bookkeeping tables managed by the service:
     - Migration history table (migration `id`, `ordering_key`, `checksum`, `state` such as `applying` or `applied`, `applied_at`).
     - Lock lease row (`locked_until`, `owner_token`) enforcing `W = 30` seconds before a lock from a crashed run is considered abandoned.
   - Because this lives in the target database, applied state and abandoned locks survive a service crash/restart so the next `status` or `apply` can inspect reality rather than trusting memory. `POST /reset` clears service state and drops/resets bookkeeping when needed.

## Three decisions

1. **Rust + Axum + Tokio (vs. Go or `actix-web`):**
   Chose Rust with `axum` and `tokio`, matching the ATAD template. `axum` extractors (`Json`, `Path`, `State`) catch invalid request shapes before handler logic runs, and Rust's type system enforces explicit handling of failure states. Rejected switching to Go or `actix-web` to keep the template foundation intact and learn Rust's ownership model.
2. **Target-DB lease row with `W = 30s` expiry (vs. in-memory `Mutex` only or Postgres advisory locks):**
   Chose a dedicated lock row with an expiration timestamp (`W = 30` seconds) inside the target database. Rejected an in-memory-only lock because it cannot coordinate across separate processes or survive a process crash cleanly, and rejected session-tied advisory locks so the `W = 30s` abandonment rule is explicit and inspectable.
3. **Direct SQL via an async Postgres driver (vs. an ORM such as Diesel or SeaORM):**
   Chose executing SQL directly with an async PostgreSQL crate (`sqlx` without ORM or `tokio-postgres`). Rejected an ORM because a migration manager runs arbitrary developer-written DDL (`CREATE TABLE`, `DROP TABLE`) and needs direct control over non-transactional statements and schema inspection.

## What is not built yet

At this stage, only the starter common contract (`/health`, `/version`, `/`, `/reset`, and `--version`) is implemented. Still to be built:

- Shared `AppState` wired into `/reset` and `AppError` JSON responses (`400`, `404`, `409`, `422`).
- `POST /databases`, `POST /migrations`, `PUT /migrations/{id}`, stable same-day ordering keys, and checksum computation.
- Async PostgreSQL connection handling and target DB bookkeeping/lock tables.
- `POST /databases/{id}/apply` (in-order execution, stop on first failure, and `dry_run` mode).
- `GET /databases/{id}/status` with checksum drift detection and interrupted-run state inspection.
- `POST /databases/{id}/rollback` to undo the most recently applied migration.
- Concurrent `apply` lock (`W = 30s`) and automated integration tests for drift, locking, and crash recovery.
- `docs/report.docx`.
