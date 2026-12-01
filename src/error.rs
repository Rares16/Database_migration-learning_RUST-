use axum::{
    Json,
    extract::rejection::{JsonRejection, PathRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;

#[derive(Debug, PartialEq, Eq)]
pub enum AppError {
    Validation(String),
    NotFound(String),
    #[allow(dead_code)]
    Conflict(String),
    #[allow(dead_code)]
    Unprocessable(String),
}

impl From<JsonRejection> for AppError {
    fn from(rejection: JsonRejection) -> Self {
        Self::Validation(rejection.body_text())
    }
}

impl From<PathRejection> for AppError {
    fn from(rejection: PathRejection) -> Self {
        Self::Validation(rejection.body_text())
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Validation(msg) => (StatusCode::BAD_REQUEST, "validation", msg),
            Self::NotFound(msg) => (StatusCode::NOT_FOUND, "not_found", msg),
            Self::Conflict(msg) => (StatusCode::CONFLICT, "conflict", msg),
            Self::Unprocessable(msg) => (StatusCode::UNPROCESSABLE_ENTITY, "unprocessable", msg),
        };
        (status, Json(json!({ "error": code, "message": message }))).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use serde_json::Value;

    async fn decode(err: AppError) -> (StatusCode, Value) {
        let response = err.into_response();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("response body should be readable");
        let body: Value = serde_json::from_slice(&bytes).expect("body should be valid json");
        (status, body)
    }

    #[tokio::test]
    async fn error_variants_map_to_contract_status_and_json() {
        let cases = [
            (
                AppError::Validation("missing name".into()),
                StatusCode::BAD_REQUEST,
                "validation",
                "missing name",
            ),
            (
                AppError::NotFound("database 1 not found".into()),
                StatusCode::NOT_FOUND,
                "not_found",
                "database 1 not found",
            ),
            (
                AppError::Conflict("migration lock active".into()),
                StatusCode::CONFLICT,
                "conflict",
                "migration lock active",
            ),
            (
                AppError::Unprocessable("invalid sql".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                "unprocessable",
                "invalid sql",
            ),
        ];

        for (err, expected_status, expected_code, expected_msg) in cases {
            let (status, body) = decode(err).await;
            assert_eq!(status, expected_status);
            assert_eq!(
                body,
                json!({ "error": expected_code, "message": expected_msg })
            );
        }
    }
}
