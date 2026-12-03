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
    Conflict(String),
    Unprocessable(String),
}

impl From<JsonRejection> for AppError {
    fn from(json_rejection: JsonRejection) -> Self {
        Self::Validation(json_rejection.body_text())
    }
}

impl From<PathRejection> for AppError {
    fn from(path_rejection: PathRejection) -> Self {
        Self::Validation(path_rejection.body_text())
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (http_status, error_code, error_message) = match self {
            Self::Validation(error_message) => {
                (StatusCode::BAD_REQUEST, "validation", error_message)
            }
            Self::NotFound(error_message) => (StatusCode::NOT_FOUND, "not_found", error_message),
            Self::Conflict(error_message) => (StatusCode::CONFLICT, "conflict", error_message),
            Self::Unprocessable(error_message) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "unprocessable",
                error_message,
            ),
        };
        (
            http_status,
            Json(json!({ "error": error_code, "message": error_message })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use serde_json::Value;

    async fn decode_error_response(app_error: AppError) -> (StatusCode, Value) {
        let http_response = app_error.into_response();
        let http_status = http_response.status();
        let body_bytes = to_bytes(http_response.into_body(), usize::MAX)
            .await
            .expect("response body should be readable");
        let parsed_body: Value =
            serde_json::from_slice(&body_bytes).expect("body should be valid json");
        (http_status, parsed_body)
    }

    #[tokio::test]
    async fn error_variants_map_to_contract_status_and_json() {
        let error_cases = [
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

        for (app_error, expected_status, expected_code, expected_message) in error_cases {
            let (actual_status, actual_body) = decode_error_response(app_error).await;
            assert_eq!(actual_status, expected_status);
            assert_eq!(
                actual_body,
                json!({ "error": expected_code, "message": expected_message })
            );
        }
    }
}
