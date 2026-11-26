//! Entry point for your project.
//!
//! Every ATAD project is a web service in a container. The four routes below
//! are the common contract and are checked automatically: keep them working
//! exactly as specified and add your own routes alongside them.
//!
//! `--version` must also keep working. It prints one line of JSON and exits 0,
//! before the async runtime starts.

mod state;
mod version;

use std::process::ExitCode;
use std::sync::OnceLock;
use std::time::Instant;

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post},
};
use serde_json::json;

use state::SharedState;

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

/// The error shape the common contract requires. Use it for every failure
/// rather than building the JSON by hand at each call site.
#[allow(dead_code)]
fn error(status: StatusCode, code: &str, message: &str) -> impl IntoResponse {
    (status, Json(json!({ "error": code, "message": message })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reset_handler_returns_no_content_and_clears_state() {
        let shared = state::shared();
        {
            let mut guard = shared.lock().expect("state mutex poisoned");
            guard.next_database_id = 4;
            guard.next_migration_id = 7;
        }

        let response = reset(State(shared.clone())).await.into_response();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let guard = shared.lock().expect("state mutex poisoned");
        assert_eq!(guard.next_database_id, 1);
        assert_eq!(guard.next_migration_id, 1);
    }
}
