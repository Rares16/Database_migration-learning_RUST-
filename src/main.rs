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
    let cli_arguments: Vec<String> = std::env::args().skip(1).collect();
    if cli_arguments
        .iter()
        .any(|cli_argument| cli_argument == "--version" || cli_argument == "-V")
    {
        println!("{}", version::as_json());
        return ExitCode::SUCCESS;
    }

    match serve() {
        Ok(()) => ExitCode::SUCCESS,
        Err(startup_error) => {
            eprintln!("error: {startup_error}");
            ExitCode::FAILURE
        }
    }
}

fn build_router(shared_state: SharedState) -> Router {
    // ---- the common contract: four routes, identical in every project ------
    Router::new()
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
        .fallback(not_found_fallback)
        .with_state(shared_state)
    // ---- your own routes go above ------------------------------------------
}

#[tokio::main]
async fn serve() -> Result<(), Box<dyn std::error::Error>> {
    STARTED.set(Instant::now()).ok();

    let shared_state = state::shared();
    let app_router = build_router(shared_state);

    let tcp_listener = tokio::net::TcpListener::bind("0.0.0.0:8080").await?;
    eprintln!(
        "listening on 0.0.0.0:8080, commit {}",
        version::current().commit
    );

    // Finish in-flight requests when Docker stops the container.
    axum::serve(tcp_listener, app_router)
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
    State(shared_state): State<SharedState>,
    request_payload: Result<Json<CreateDatabaseRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Database>), AppError> {
    let Json(create_request) = request_payload?;
    let database_name = require_non_empty(&create_request.name, "name")?;
    let database_dsn = require_non_empty(&create_request.dsn, "dsn")?;
    db::validate_dsn(database_dsn)?;

    let created_database = shared_state
        .lock()
        .expect("state mutex poisoned")
        .add_database(database_name.to_string(), database_dsn.to_string());

    Ok((StatusCode::CREATED, Json(created_database)))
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

fn require_non_empty<'a>(raw_value: &'a str, field_name: &str) -> Result<&'a str, AppError> {
    let trimmed_value = raw_value.trim();
    if trimmed_value.is_empty() {
        return Err(AppError::Validation(format!(
            "{field_name} must not be empty"
        )));
    }
    Ok(trimmed_value)
}

async fn create_migration(
    State(shared_state): State<SharedState>,
    request_payload: Result<Json<CreateMigrationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Migration>), AppError> {
    let Json(create_request) = request_payload?;
    let migration_name = require_non_empty(&create_request.name, "name")?;
    let up_sql = require_non_empty(&create_request.up, "up")?;
    let down_sql = require_non_empty(&create_request.down, "down")?;

    let created_migration = shared_state
        .lock()
        .expect("state mutex poisoned")
        .add_migration(
            migration_name.to_string(),
            up_sql.to_string(),
            down_sql.to_string(),
        );

    Ok((StatusCode::CREATED, Json(created_migration)))
}

async fn update_migration(
    State(shared_state): State<SharedState>,
    path_id: Result<Path<u64>, PathRejection>,
    request_payload: Result<Json<UpdateMigrationRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Migration>), AppError> {
    let Path(migration_id) = path_id?;
    let Json(update_request) = request_payload?;

    let optional_name = match update_request.name.as_deref() {
        Some(raw_name) => Some(require_non_empty(raw_name, "name")?.to_string()),
        None => None,
    };
    let up_sql = require_non_empty(&update_request.up, "up")?;
    let down_sql = require_non_empty(&update_request.down, "down")?;

    let updated_migration = shared_state
        .lock()
        .expect("state mutex poisoned")
        .update_migration(
            migration_id,
            optional_name,
            up_sql.to_string(),
            down_sql.to_string(),
        )
        .ok_or_else(|| AppError::NotFound(format!("migration {migration_id} not found")))?;

    Ok((StatusCode::OK, Json(updated_migration)))
}

#[derive(Deserialize)]
struct ApplyRequest {
    dry_run: bool,
}

fn snapshot_database_and_migrations(
    shared_state: &SharedState,
    database_id: u64,
) -> Result<(Database, Vec<Migration>), AppError> {
    let state_guard = shared_state.lock().expect("state mutex poisoned");
    let target_database = state_guard
        .get_database(database_id)
        .ok_or_else(|| AppError::NotFound(format!("database {database_id} not found")))?;
    Ok((target_database, state_guard.migrations.clone()))
}

async fn database_status(
    State(shared_state): State<SharedState>,
    path_id: Result<Path<u64>, PathRejection>,
) -> Result<(StatusCode, Json<DatabaseStatus>), AppError> {
    let Path(database_id) = path_id?;
    let (target_database, migrations) =
        snapshot_database_and_migrations(&shared_state, database_id)?;
    let status_report = runner::get_status(&target_database, &migrations).await?;
    Ok((StatusCode::OK, Json(status_report)))
}

async fn apply_database(
    State(shared_state): State<SharedState>,
    path_id: Result<Path<u64>, PathRejection>,
    request_payload: Result<Json<ApplyRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<ApplyResult>), AppError> {
    let Path(database_id) = path_id?;
    let Json(apply_request) = request_payload?;
    let (target_database, migrations) =
        snapshot_database_and_migrations(&shared_state, database_id)?;
    let apply_result =
        runner::apply_migrations(&target_database, &migrations, apply_request.dry_run).await?;
    Ok((StatusCode::OK, Json(apply_result)))
}

async fn rollback_database(
    State(shared_state): State<SharedState>,
    path_id: Result<Path<u64>, PathRejection>,
) -> Result<(StatusCode, Json<RollbackResult>), AppError> {
    let Path(database_id) = path_id?;
    let (target_database, migrations) =
        snapshot_database_and_migrations(&shared_state, database_id)?;
    let rollback_result = runner::rollback_last_migration(&target_database, &migrations).await?;
    Ok((StatusCode::OK, Json(rollback_result)))
}

async fn not_found_fallback() -> AppError {
    AppError::NotFound("route not found".into())
}

async fn version_route() -> impl IntoResponse {
    ([("content-type", "application/json")], version::as_json())
}

async fn health() -> impl IntoResponse {
    let uptime_seconds = STARTED
        .get()
        .map(|started_instant| started_instant.elapsed().as_secs())
        .unwrap_or(0);
    Json(json!({ "status": "ok", "uptime_seconds": uptime_seconds }))
}

/// The identity page. Replace the placeholders with your own details; the
/// marking script reads this page.
async fn index() -> impl IntoResponse {
    let app_name = version::current().app;
    Html(format!(
        "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\">\n\
         <title>{app_name}</title><body>\n\
         <h1>{app_name}</h1>\n\
         <p>Dodenciu Rares, group 1</p>\n\
         <p>Project 11: Database Migration Manager</p>\n\
         </body></html>"
    ))
}

/// Discards everything the service holds, so tests can start from a known state
/// without restarting the container. If your project persists data, this clears
/// what was persisted too.
async fn reset(State(shared_state): State<SharedState>) -> impl IntoResponse {
    let (registered_databases, migrations) = {
        let mut state_guard = shared_state.lock().expect("state mutex poisoned");
        let databases_snapshot = state_guard.databases.clone();
        let migrations_snapshot = state_guard.migrations.clone();
        state_guard.reset();
        (databases_snapshot, migrations_snapshot)
    };

    runner::reset_databases(&registered_databases, &migrations).await;
    StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::extract::FromRequest;
    use axum::http::Request;
    use serde_json::Value;
    use std::net::TcpListener;
    use tower::ServiceExt;

    async fn send_json_request(
        app_router: &Router,
        http_method: &str,
        request_uri: &str,
        json_body: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut request_builder = Request::builder().method(http_method).uri(request_uri);
        let request_body = match json_body {
            Some(payload_text) => {
                request_builder = request_builder.header("content-type", "application/json");
                Body::from(payload_text.to_string())
            }
            None => Body::empty(),
        };
        let http_request = request_builder
            .body(request_body)
            .expect("request should build");

        let http_response = app_router
            .clone()
            .oneshot(http_request)
            .await
            .expect("router call should succeed");
        let http_status = http_response.status();
        let body_bytes = to_bytes(http_response.into_body(), usize::MAX)
            .await
            .expect("body should be readable");
        let parsed_body = if body_bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body_bytes).expect("body should be valid json")
        };
        (http_status, parsed_body)
    }

    fn unreachable_postgres_dsn() -> String {
        let ephemeral_listener =
            TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
        let unused_port = ephemeral_listener
            .local_addr()
            .expect("local_addr should succeed")
            .port();
        drop(ephemeral_listener);
        format!("postgres://postgres:postgres@127.0.0.1:{unused_port}/dev?sslmode=disable")
    }

    #[tokio::test]
    async fn reset_handler_returns_no_content_and_clears_state() {
        let shared_state = state::shared();
        {
            let mut state_guard = shared_state.lock().expect("state mutex poisoned");
            state_guard.add_database("dev".into(), "postgres://localhost/dev".into());
            state_guard.next_migration_id = 7;
        }

        let http_response = reset(State(shared_state.clone())).await.into_response();
        assert_eq!(http_response.status(), StatusCode::NO_CONTENT);

        let state_guard = shared_state.lock().expect("state mutex poisoned");
        assert_eq!(state_guard.next_database_id, 1);
        assert_eq!(state_guard.next_migration_id, 1);
        assert!(state_guard.databases.is_empty());
    }

    #[tokio::test]
    async fn create_database_assigns_ids_and_returns_created() {
        let shared_state = state::shared();

        let (first_status, Json(first_database)) = create_database(
            State(shared_state.clone()),
            Ok(Json(CreateDatabaseRequest {
                name: " dev ".into(),
                dsn: "postgres://postgres:postgres@db:5432/dev".into(),
            })),
        )
        .await
        .expect("valid request should succeed");

        assert_eq!(first_status, StatusCode::CREATED);
        assert_eq!(first_database.id, 1);
        assert_eq!(first_database.name, "dev");

        let (second_status, Json(second_database)) = create_database(
            State(shared_state),
            Ok(Json(CreateDatabaseRequest {
                name: "prod".into(),
                dsn: "postgres://postgres:postgres@db:5432/prod".into(),
            })),
        )
        .await
        .expect("second request should succeed");

        assert_eq!(second_status, StatusCode::CREATED);
        assert_eq!(second_database.id, 2);
    }

    #[tokio::test]
    async fn create_database_rejects_empty_fields() {
        let shared_state = state::shared();

        let empty_name_error = create_database(
            State(shared_state.clone()),
            Ok(Json(CreateDatabaseRequest {
                name: "   ".into(),
                dsn: "postgres://localhost/dev".into(),
            })),
        )
        .await
        .expect_err("empty name should fail");
        assert_eq!(
            empty_name_error,
            AppError::Validation("name must not be empty".into())
        );

        let empty_dsn_error = create_database(
            State(shared_state.clone()),
            Ok(Json(CreateDatabaseRequest {
                name: "dev".into(),
                dsn: "".into(),
            })),
        )
        .await
        .expect_err("empty dsn should fail");
        assert_eq!(
            empty_dsn_error,
            AppError::Validation("dsn must not be empty".into())
        );

        let invalid_scheme_error = create_database(
            State(shared_state),
            Ok(Json(CreateDatabaseRequest {
                name: "dev".into(),
                dsn: "mysql://localhost/dev".into(),
            })),
        )
        .await
        .expect_err("non-postgres dsn should fail");
        assert!(matches!(invalid_scheme_error, AppError::Validation(_)));
    }

    #[tokio::test]
    async fn create_database_rejects_malformed_json_with_validation_error() {
        let shared_state = state::shared();
        let http_request = Request::builder()
            .method("POST")
            .uri("/databases")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(r#"{"name":"dev"}"#))
            .expect("request should build");

        let request_payload =
            Result::<Json<CreateDatabaseRequest>, JsonRejection>::from_request(http_request, &())
                .await
                .expect("Result<Json, JsonRejection> extraction never fails");

        let http_response = create_database(State(shared_state), request_payload)
            .await
            .into_response();
        assert_eq!(http_response.status(), StatusCode::BAD_REQUEST);

        let body_bytes = to_bytes(http_response.into_body(), usize::MAX)
            .await
            .expect("body should be readable");
        let parsed_body: Value = serde_json::from_slice(&body_bytes).expect("body should be json");
        assert_eq!(parsed_body["error"], "validation");
    }

    #[tokio::test]
    async fn create_and_update_migration_workflow() {
        let shared_state = state::shared();

        let (create_status, Json(created_migration)) = create_migration(
            State(shared_state.clone()),
            Ok(Json(CreateMigrationRequest {
                name: "create_users".into(),
                up: "CREATE TABLE users (id int primary key);".into(),
                down: "DROP TABLE users;".into(),
            })),
        )
        .await
        .expect("create_migration should succeed");

        assert_eq!(create_status, StatusCode::CREATED);
        assert_eq!(created_migration.id, 1);
        assert_eq!(created_migration.name, "create_users");
        assert_eq!(created_migration.checksum.len(), 64);

        let (update_status, Json(updated_migration)) = update_migration(
            State(shared_state.clone()),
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
        assert_eq!(updated_migration.id, 1);
        assert_eq!(updated_migration.name, "create_users");
        assert_eq!(
            updated_migration.ordering_key,
            created_migration.ordering_key
        );
        assert_ne!(updated_migration.checksum, created_migration.checksum);

        let not_found_error = update_migration(
            State(shared_state),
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
            not_found_error,
            AppError::NotFound("migration 99 not found".into())
        );
    }

    #[tokio::test]
    async fn create_migration_rejects_empty_fields() {
        let shared_state = state::shared();

        let validation_error = create_migration(
            State(shared_state),
            Ok(Json(CreateMigrationRequest {
                name: "create_users".into(),
                up: "   ".into(),
                down: "DROP TABLE users;".into(),
            })),
        )
        .await
        .expect_err("empty up should fail");

        assert_eq!(
            validation_error,
            AppError::Validation("up must not be empty".into())
        );
    }

    #[tokio::test]
    async fn apply_database_returns_not_found_for_missing_database() {
        let shared_state = state::shared();

        let not_found_error = apply_database(
            State(shared_state),
            Ok(Path(42)),
            Ok(Json(ApplyRequest { dry_run: true })),
        )
        .await
        .expect_err("unknown database should fail");

        assert_eq!(
            not_found_error,
            AppError::NotFound("database 42 not found".into())
        );
    }

    #[tokio::test]
    async fn apply_database_returns_unprocessable_when_database_is_unreachable() {
        let shared_state = state::shared();
        {
            let mut state_guard = shared_state.lock().expect("state mutex poisoned");
            state_guard.add_database("dev".into(), unreachable_postgres_dsn());
        }

        let unreachable_error = apply_database(
            State(shared_state),
            Ok(Path(1)),
            Ok(Json(ApplyRequest { dry_run: false })),
        )
        .await
        .expect_err("unreachable database should return unprocessable");

        assert!(matches!(unreachable_error, AppError::Unprocessable(_)));
    }

    #[tokio::test]
    async fn database_status_returns_not_found_for_missing_database() {
        let shared_state = state::shared();

        let not_found_error = database_status(State(shared_state), Ok(Path(99)))
            .await
            .expect_err("unknown database should fail");

        assert_eq!(
            not_found_error,
            AppError::NotFound("database 99 not found".into())
        );
    }

    #[tokio::test]
    async fn rollback_database_returns_not_found_for_missing_database() {
        let shared_state = state::shared();

        let not_found_error = rollback_database(State(shared_state), Ok(Path(99)))
            .await
            .expect_err("unknown database should fail");

        assert_eq!(
            not_found_error,
            AppError::NotFound("database 99 not found".into())
        );
    }

    #[tokio::test]
    async fn rollback_database_returns_unprocessable_when_database_is_unreachable() {
        let shared_state = state::shared();
        {
            let mut state_guard = shared_state.lock().expect("state mutex poisoned");
            state_guard.add_database("dev".into(), unreachable_postgres_dsn());
        }

        let unreachable_error = rollback_database(State(shared_state), Ok(Path(1)))
            .await
            .expect_err("unreachable database should return unprocessable");

        assert!(matches!(unreachable_error, AppError::Unprocessable(_)));
    }

    #[tokio::test]
    async fn router_common_contract_routes_match_specification() {
        let app_router = build_router(state::shared());

        let (health_status, health_body) =
            send_json_request(&app_router, "GET", "/health", None).await;
        assert_eq!(health_status, StatusCode::OK);
        assert_eq!(health_body["status"], "ok");
        assert!(health_body["uptime_seconds"].is_u64());

        let (version_status, version_body) =
            send_json_request(&app_router, "GET", "/version", None).await;
        assert_eq!(version_status, StatusCode::OK);
        assert_eq!(version_body["app"], "atad-project");

        let index_request = Request::builder()
            .method("GET")
            .uri("/")
            .body(Body::empty())
            .expect("request should build");
        let index_response = app_router
            .clone()
            .oneshot(index_request)
            .await
            .expect("router call should succeed");
        assert_eq!(index_response.status(), StatusCode::OK);
        let index_bytes = to_bytes(index_response.into_body(), usize::MAX)
            .await
            .expect("body should be readable");
        let index_html = String::from_utf8(index_bytes.to_vec()).expect("utf8 html");
        assert!(index_html.contains("Dodenciu Rares, group 1"));
        assert!(index_html.contains("Project 11: Database Migration Manager"));

        let (reset_status, _) = send_json_request(&app_router, "POST", "/reset", None).await;
        assert_eq!(reset_status, StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn router_full_api_and_reset_lifecycle() {
        let app_router = build_router(state::shared());
        let unreachable_dsn = unreachable_postgres_dsn();

        let (create_database_status, create_database_body) = send_json_request(
            &app_router,
            "POST",
            "/databases",
            Some(&format!(r#"{{"name":"dev","dsn":"{unreachable_dsn}"}}"#)),
        )
        .await;
        assert_eq!(create_database_status, StatusCode::CREATED);
        assert_eq!(create_database_body["id"], 1);

        let (create_migration_status, create_migration_body) = send_json_request(
            &app_router,
            "POST",
            "/migrations",
            Some(r#"{"name":"create_users","up":"CREATE TABLE users (id int);","down":"DROP TABLE users;"}"#),
        )
        .await;
        assert_eq!(create_migration_status, StatusCode::CREATED);
        assert_eq!(create_migration_body["id"], 1);

        let (update_migration_status, update_migration_body) = send_json_request(
            &app_router,
            "PUT",
            "/migrations/1",
            Some(r#"{"up":"CREATE TABLE users (id int, email text);","down":"DROP TABLE users;"}"#),
        )
        .await;
        assert_eq!(update_migration_status, StatusCode::OK);
        assert_ne!(
            update_migration_body["checksum"],
            create_migration_body["checksum"]
        );

        let (bad_id_status, bad_id_body) =
            send_json_request(&app_router, "GET", "/databases/abc/status", None).await;
        assert_eq!(bad_id_status, StatusCode::BAD_REQUEST);
        assert_eq!(bad_id_body["error"], "validation");

        let (missing_status, missing_body) =
            send_json_request(&app_router, "GET", "/databases/99/status", None).await;
        assert_eq!(missing_status, StatusCode::NOT_FOUND);
        assert_eq!(missing_body["error"], "not_found");

        let (apply_status, apply_body) = send_json_request(
            &app_router,
            "POST",
            "/databases/1/apply",
            Some(r#"{"dry_run":false}"#),
        )
        .await;
        assert_eq!(apply_status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(apply_body["error"], "unprocessable");

        let (reset_status, _) = send_json_request(&app_router, "POST", "/reset", None).await;
        assert_eq!(reset_status, StatusCode::NO_CONTENT);

        let (recreated_status, recreated_body) = send_json_request(
            &app_router,
            "POST",
            "/databases",
            Some(r#"{"name":"dev","dsn":"postgres://postgres:postgres@db:5432/dev?sslmode=disable"}"#),
        )
        .await;
        assert_eq!(recreated_status, StatusCode::CREATED);
        assert_eq!(recreated_body["id"], 1);
    }

    #[tokio::test]
    async fn router_returns_contract_errors_for_edge_cases() {
        let app_router = build_router(state::shared());
        let unreachable_dsn = unreachable_postgres_dsn();

        let (create_status, _) = send_json_request(
            &app_router,
            "POST",
            "/databases",
            Some(&format!(r#"{{"name":"dev","dsn":"{unreachable_dsn}"}}"#)),
        )
        .await;
        assert_eq!(create_status, StatusCode::CREATED);

        let (bad_apply_status, bad_apply_body) =
            send_json_request(&app_router, "POST", "/databases/1/apply", Some("{}")).await;
        assert_eq!(bad_apply_status, StatusCode::BAD_REQUEST);
        assert_eq!(bad_apply_body["error"], "validation");

        let (bad_migration_id_status, bad_migration_id_body) = send_json_request(
            &app_router,
            "PUT",
            "/migrations/abc",
            Some(r#"{"up":"SELECT 1;","down":"SELECT 1;"}"#),
        )
        .await;
        assert_eq!(bad_migration_id_status, StatusCode::BAD_REQUEST);
        assert_eq!(bad_migration_id_body["error"], "validation");

        let (missing_rollback_status, missing_rollback_body) =
            send_json_request(&app_router, "POST", "/databases/99/rollback", None).await;
        assert_eq!(missing_rollback_status, StatusCode::NOT_FOUND);
        assert_eq!(missing_rollback_body["error"], "not_found");

        let (dry_run_status, dry_run_body) = send_json_request(
            &app_router,
            "POST",
            "/databases/1/apply",
            Some(r#"{"dry_run":true}"#),
        )
        .await;
        assert_eq!(dry_run_status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(dry_run_body["error"], "unprocessable");

        let (create_migration_status, _) = send_json_request(
            &app_router,
            "POST",
            "/migrations",
            Some(r#"{"name":"create_users","up":"CREATE TABLE users (id int);","down":"DROP TABLE users;"}"#),
        )
        .await;
        assert_eq!(create_migration_status, StatusCode::CREATED);

        let (empty_name_update_status, empty_name_update_body) = send_json_request(
            &app_router,
            "PUT",
            "/migrations/1",
            Some(r#"{"name":"   ","up":"SELECT 1;","down":"SELECT 1;"}"#),
        )
        .await;
        assert_eq!(empty_name_update_status, StatusCode::BAD_REQUEST);
        assert_eq!(empty_name_update_body["error"], "validation");

        let (unknown_route_status, unknown_route_body) =
            send_json_request(&app_router, "GET", "/unknown", None).await;
        assert_eq!(unknown_route_status, StatusCode::NOT_FOUND);
        assert_eq!(unknown_route_body["error"], "not_found");
    }
}
