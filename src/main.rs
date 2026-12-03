//! Entry point for your project.
//!
//! Every ATAD project is a web service in a container. The four routes below
//! are the common contract and are checked automatically: keep them working
//! exactly as specified and add your own routes alongside them.
//!
//! `--version` must also keep working. It prints one line of JSON and exits 0,
//! before the async runtime starts.

mod db;
mod error;
mod lock;
mod migration;
mod recovery;
mod runner;
mod state;
mod version;

use std::process::ExitCode;
use std::sync::OnceLock;
use std::time::Instant;

use axum::{
    Json, Router,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post, put},
};
use serde::Deserialize;
use serde_json::json;

use error::AppError;
use migration::Migration;
use runner::{ApplyResult, DatabaseStatus, RollbackResult};
use state::{Database, SharedState};

/// The moment the process came up; `/health` reports the difference.
static STARTED: OnceLock<Instant> = OnceLock::new();

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--version" || a == "-V") {
        println!("{}", version::as_json());
        return ExitCode::SUCCESS;
    }

    match serve() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    STARTED.set(Instant::now()).ok();

    let shared_state = state::shared();

    // ---- the common contract: four routes, identical in every project ------
    let app = Router::new()
        .route("/databases", post(create_database))
        .route("/databases/{id}/status", get(database_status))
        .route("/databases/{id}/apply", post(apply_database))
        .route("/databases/{id}/rollback", post(rollback_database))
        .route("/migrations", post(create_migration))
        .route("/migrations/{id}", put(update_migration))
        .route("/version", get(version_route))
        .route("/health", get(health))
        .route("/", get(index))
        .route("/reset", post(reset))
        .with_state(shared_state);
    // ---- your own routes go above ------------------------------------------

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    eprintln!(
        "listening on 0.0.0.0:8080, commit {}",
        version::current().commit
    );

    // Finish in-flight requests when Docker stops the container.
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

#[derive(Deserialize)]
struct CreateDatabaseRequest {
    name: String,
    dsn: String,
}

async fn create_database(
    State(state): State<SharedState>,
    payload: Result<Json<CreateDatabaseRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Database>), AppError> {
    let Json(req) = payload?;
    let name = require_non_empty(&req.name, "name")?;
    let dsn = require_non_empty(&req.dsn, "dsn")?;
    db::validate_dsn(dsn)?;

    let db = state
        .lock()
        .expect("state mutex poisoned")
        .add_database(name.to_string(), dsn.to_string());

    Ok((StatusCode::CREATED, Json(db)))
}

#[derive(Deserialize)]
struct CreateMigrationRequest {
    name: String,
    up: String,
    down: String,
}

#[derive(Deserialize)]
struct UpdateMigrationRequest {
    name: Option<String>,
    up: String,
    down: String,
}

fn require_non_empty<'a>(value: &'a str, field: &str) -> Result<&'a str, AppError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(AppError::Validation(format!("{field} must not be empty")));
    }
    Ok(trimmed)
}

async fn create_migration(
    State(state): State<SharedState>,
    payload: Result<Json<CreateMigrationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Migration>), AppError> {
    let Json(req) = payload?;
    let name = require_non_empty(&req.name, "name")?;
    let up = require_non_empty(&req.up, "up")?;
    let down = require_non_empty(&req.down, "down")?;

    let migration = state.lock().expect("state mutex poisoned").add_migration(
        name.to_string(),
        up.to_string(),
        down.to_string(),
    );

    Ok((StatusCode::CREATED, Json(migration)))
}

async fn update_migration(
    State(state): State<SharedState>,
    id: Result<Path<u64>, PathRejection>,
    payload: Result<Json<UpdateMigrationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Migration>), AppError> {
    let Path(id) = id?;
    let Json(req) = payload?;

    let name = match req.name.as_deref() {
        Some(raw) => Some(require_non_empty(raw, "name")?.to_string()),
        None => None,
    };
    let up = require_non_empty(&req.up, "up")?;
    let down = require_non_empty(&req.down, "down")?;

    let updated = state
        .lock()
        .expect("state mutex poisoned")
        .update_migration(id, name, up.to_string(), down.to_string())
        .ok_or_else(|| AppError::NotFound(format!("migration {id} not found")))?;

    Ok((StatusCode::OK, Json(updated)))
}

#[derive(Deserialize)]
struct ApplyRequest {
    dry_run: bool,
}

fn snapshot_database_and_migrations(
    state: &SharedState,
    id: u64,
) -> Result<(Database, Vec<Migration>), AppError> {
    let guard = state.lock().expect("state mutex poisoned");
    let db = guard
        .get_database(id)
        .ok_or_else(|| AppError::NotFound(format!("database {id} not found")))?;
    Ok((db, guard.migrations.clone()))
}

async fn database_status(
    State(state): State<SharedState>,
    id: Result<Path<u64>, PathRejection>,
) -> Result<(StatusCode, Json<DatabaseStatus>), AppError> {
    let Path(id) = id?;
    let (database, migrations) = snapshot_database_and_migrations(&state, id)?;
    let status = runner::get_status(&database, &migrations).await?;
    Ok((StatusCode::OK, Json(status)))
}

async fn apply_database(
    State(state): State<SharedState>,
    id: Result<Path<u64>, PathRejection>,
    payload: Result<Json<ApplyRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ApplyResult>), AppError> {
    let Path(id) = id?;
    let Json(req) = payload?;
    let (database, migrations) = snapshot_database_and_migrations(&state, id)?;
    let result = runner::apply_migrations(&database, &migrations, req.dry_run).await?;
    Ok((StatusCode::OK, Json(result)))
}

async fn rollback_database(
    State(state): State<SharedState>,
    id: Result<Path<u64>, PathRejection>,
) -> Result<(StatusCode, Json<RollbackResult>), AppError> {
    let Path(id) = id?;
    let (database, migrations) = snapshot_database_and_migrations(&state, id)?;
    let result = runner::rollback_last_migration(&database, &migrations).await?;
    Ok((StatusCode::OK, Json(result)))
}

async fn version_route() -> impl IntoResponse {
    ([("content-type", "application/json")], version::as_json())
}

async fn health() -> impl IntoResponse {
    let uptime = STARTED.get().map(|s| s.elapsed().as_secs()).unwrap_or(0);
    Json(json!({ "status": "ok", "uptime_seconds": uptime }))
}

/// The identity page. Replace the placeholders with your own details; the
/// marking script reads this page.
async fn index() -> impl IntoResponse {
    let app = version::current().app;
    Html(format!(
        "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\">\n\
         <title>{app}</title><body>\n\
         <h1>{app}</h1>\n\
         <p>Dodenciu Rares, group 1</p>\n\
         <p>Project 11: Database Migration Manager</p>\n\
         </body></html>"
    ))
}

/// Discards everything the service holds, so tests can start from a known state
/// without restarting the container. If your project persists data, this clears
/// what was persisted too.
async fn reset(State(state): State<SharedState>) -> impl IntoResponse {
    state.lock().expect("state mutex poisoned").reset();
    StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::extract::FromRequest;
    use axum::http::Request;
    use serde_json::Value;

    #[tokio::test]
    async fn reset_handler_returns_no_content_and_clears_state() {
        let shared = state::shared();
        {
            let mut guard = shared.lock().expect("state mutex poisoned");
            guard.add_database("dev".into(), "postgres://localhost/dev".into());
            guard.next_migration_id = 7;
        }

        let response = reset(State(shared.clone())).await.into_response();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let guard = shared.lock().expect("state mutex poisoned");
        assert_eq!(guard.next_database_id, 1);
        assert_eq!(guard.next_migration_id, 1);
        assert!(guard.databases.is_empty());
    }

    #[tokio::test]
    async fn create_database_assigns_ids_and_returns_created() {
        let shared = state::shared();

        let (status, Json(first)) = create_database(
            State(shared.clone()),
            Ok(Json(CreateDatabaseRequest {
                name: " dev ".into(),
                dsn: "postgres://postgres:postgres@db:5432/dev".into(),
            })),
        )
        .await
        .expect("valid request should succeed");

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(first.id, 1);
        assert_eq!(first.name, "dev");

        let (status2, Json(second)) = create_database(
            State(shared),
            Ok(Json(CreateDatabaseRequest {
                name: "prod".into(),
                dsn: "postgres://postgres:postgres@db:5432/prod".into(),
            })),
        )
        .await
        .expect("second request should succeed");

        assert_eq!(status2, StatusCode::CREATED);
        assert_eq!(second.id, 2);
    }

    #[tokio::test]
    async fn create_database_rejects_empty_fields() {
        let shared = state::shared();

        let err = create_database(
            State(shared.clone()),
            Ok(Json(CreateDatabaseRequest {
                name: "   ".into(),
                dsn: "postgres://localhost/dev".into(),
            })),
        )
        .await
        .expect_err("empty name should fail");
        assert_eq!(err, AppError::Validation("name must not be empty".into()));

        let err = create_database(
            State(shared.clone()),
            Ok(Json(CreateDatabaseRequest {
                name: "dev".into(),
                dsn: "".into(),
            })),
        )
        .await
        .expect_err("empty dsn should fail");
        assert_eq!(err, AppError::Validation("dsn must not be empty".into()));

        let err = create_database(
            State(shared),
            Ok(Json(CreateDatabaseRequest {
                name: "dev".into(),
                dsn: "mysql://localhost/dev".into(),
            })),
        )
        .await
        .expect_err("non-postgres dsn should fail");
        assert!(matches!(err, AppError::Validation(_)));
    }

    #[tokio::test]
    async fn create_database_rejects_malformed_json_with_validation_error() {
        let shared = state::shared();
        let req = Request::builder()
            .method("POST")
            .uri("/databases")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(r#"{"name":"dev"}"#))
            .expect("request should build");

        let payload = Result::<Json<CreateDatabaseRequest>, JsonRejection>::from_request(req, &())
            .await
            .expect("Result<Json, JsonRejection> extraction never fails");

        let response = create_database(State(shared), payload)
            .await
            .into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body should be readable");
        let body: Value = serde_json::from_slice(&bytes).expect("body should be json");
        assert_eq!(body["error"], "validation");
    }

    #[tokio::test]
    async fn create_and_update_migration_workflow() {
        let shared = state::shared();

        let (status, Json(created)) = create_migration(
            State(shared.clone()),
            Ok(Json(CreateMigrationRequest {
                name: "create_users".into(),
                up: "CREATE TABLE users (id int primary key);".into(),
                down: "DROP TABLE users;".into(),
            })),
        )
        .await
        .expect("create_migration should succeed");

        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(created.id, 1);
        assert_eq!(created.name, "create_users");
        assert_eq!(created.checksum.len(), 64);

        let (update_status, Json(updated)) = update_migration(
            State(shared.clone()),
            Ok(Path(1)),
            Ok(Json(UpdateMigrationRequest {
                name: None,
                up: "CREATE TABLE users (id int primary key, email text);".into(),
                down: "DROP TABLE users;".into(),
            })),
        )
        .await
        .expect("update_migration should succeed without name");

        assert_eq!(update_status, StatusCode::OK);
        assert_eq!(updated.id, 1);
        assert_eq!(updated.name, "create_users");
        assert_eq!(updated.ordering_key, created.ordering_key);
        assert_ne!(updated.checksum, created.checksum);

        let not_found = update_migration(
            State(shared),
            Ok(Path(99)),
            Ok(Json(UpdateMigrationRequest {
                name: None,
                up: "SELECT 1;".into(),
                down: "SELECT 1;".into(),
            })),
        )
        .await
        .expect_err("unknown id should return NotFound");

        assert_eq!(
            not_found,
            AppError::NotFound("migration 99 not found".into())
        );
    }

    #[tokio::test]
    async fn create_migration_rejects_empty_fields() {
        let shared = state::shared();

        let err = create_migration(
            State(shared),
            Ok(Json(CreateMigrationRequest {
                name: "create_users".into(),
                up: "   ".into(),
                down: "DROP TABLE users;".into(),
            })),
        )
        .await
        .expect_err("empty up should fail");

        assert_eq!(err, AppError::Validation("up must not be empty".into()));
    }

    #[tokio::test]
    async fn apply_database_returns_not_found_for_missing_database() {
        let shared = state::shared();

        let err = apply_database(
            State(shared),
            Ok(Path(42)),
            Ok(Json(ApplyRequest { dry_run: true })),
        )
        .await
        .expect_err("unknown database should fail");

        assert_eq!(err, AppError::NotFound("database 42 not found".into()));
    }

    #[tokio::test]
    async fn apply_database_returns_unprocessable_when_database_is_unreachable() {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
        let port = listener
            .local_addr()
            .expect("local_addr should succeed")
            .port();
        drop(listener);

        let shared = state::shared();
        {
            let mut guard = shared.lock().expect("state mutex poisoned");
            guard.add_database(
                "dev".into(),
                format!("postgres://postgres:postgres@127.0.0.1:{port}/dev?sslmode=disable"),
            );
        }

        let err = apply_database(
            State(shared),
            Ok(Path(1)),
            Ok(Json(ApplyRequest { dry_run: false })),
        )
        .await
        .expect_err("unreachable database should return unprocessable");

        assert!(matches!(err, AppError::Unprocessable(_)));
    }

    #[tokio::test]
    async fn database_status_returns_not_found_for_missing_database() {
        let shared = state::shared();

        let err = database_status(State(shared), Ok(Path(99)))
            .await
            .expect_err("unknown database should fail");

        assert_eq!(err, AppError::NotFound("database 99 not found".into()));
    }

    #[tokio::test]
    async fn rollback_database_returns_not_found_for_missing_database() {
        let shared = state::shared();

        let err = rollback_database(State(shared), Ok(Path(99)))
            .await
            .expect_err("unknown database should fail");

        assert_eq!(err, AppError::NotFound("database 99 not found".into()));
    }

    #[tokio::test]
    async fn rollback_database_returns_unprocessable_when_database_is_unreachable() {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
        let port = listener
            .local_addr()
            .expect("local_addr should succeed")
            .port();
        drop(listener);

        let shared = state::shared();
        {
            let mut guard = shared.lock().expect("state mutex poisoned");
            guard.add_database(
                "dev".into(),
                format!("postgres://postgres:postgres@127.0.0.1:{port}/dev?sslmode=disable"),
            );
        }

        let err = rollback_database(State(shared), Ok(Path(1)))
            .await
            .expect_err("unreachable database should return unprocessable");

        assert!(matches!(err, AppError::Unprocessable(_)));
    }
}
