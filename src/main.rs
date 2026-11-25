//! Entry point for your project.
//!
//! Every ATAD project is a web service in a container. The four routes below
//! are the common contract and are checked automatically: keep them working
//! exactly as specified and add your own routes alongside them.
//!
//! `--version` must also keep working. It prints one line of JSON and exits 0,
//! before the async runtime starts.

mod version;

use std::process::ExitCode;
use std::sync::OnceLock;
use std::time::Instant;

use axum::{
    Json, Router,
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::{get, post},
};
use serde_json::json;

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

    // ---- the common contract: four routes, identical in every project ------
    let app = Router::new()
        .route("/version", get(version_route))
        .route("/health", get(health))
        .route("/", get(index))
        .route("/reset", post(reset));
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
async fn reset() -> impl IntoResponse {
    // TODO: clear your own state here.
    StatusCode::NO_CONTENT
}

/// The error shape the common contract requires. Use it for every failure
/// rather than building the JSON by hand at each call site.
#[allow(dead_code)]
fn error(status: StatusCode, code: &str, message: &str) -> impl IntoResponse {
    (status, Json(json!({ "error": code, "message": message })))
}
