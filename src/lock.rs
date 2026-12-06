use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Duration, Utc};
use tokio_postgres::Client;

use crate::error::AppError;

pub const LOCK_TTL_SECONDS: i64 = 30;
const LOCK_ROW_ID: i32 = 1;

static NEXT_TOKEN_SEQUENCE: AtomicU64 = AtomicU64::new(1);

pub fn next_owner_token() -> String {
    let token_sequence = NEXT_TOKEN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let current_nanos = Utc::now().timestamp_nanos_opt().unwrap_or(0);
    format!("{current_nanos}-{token_sequence}")
}

pub fn lease_window(acquired_time: DateTime<Utc>) -> (DateTime<Utc>, DateTime<Utc>) {
    (
        acquired_time,
        acquired_time + Duration::seconds(LOCK_TTL_SECONDS),
    )
}

#[cfg(test)]
pub fn is_expired(expires_at: DateTime<Utc>, current_time: DateTime<Utc>) -> bool {
    expires_at <= current_time
}

pub async fn acquire(postgres_client: &Client) -> Result<String, AppError> {
    ensure_lock_table(postgres_client).await?;

    let owner_token = next_owner_token();
    let (acquired_at, expires_at) = lease_window(Utc::now());

    let locked_row = postgres_client
        .query_opt(
            "INSERT INTO _atad_migration_lock (lock_id, owner_token, acquired_at, expires_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (lock_id) DO UPDATE SET
                owner_token = EXCLUDED.owner_token,
                acquired_at = EXCLUDED.acquired_at,
                expires_at = EXCLUDED.expires_at
             WHERE _atad_migration_lock.expires_at <= $3
             RETURNING lock_id",
            &[&LOCK_ROW_ID, &owner_token, &acquired_at, &expires_at],
        )
        .await
        .map_err(|lock_error| {
            AppError::Unprocessable(format!("failed to acquire migration lock: {lock_error}"))
        })?;

    if locked_row.is_none() {
        return Err(AppError::Conflict(
            "another migration operation is already in progress".into(),
        ));
    }

    Ok(owner_token)
}

pub async fn refresh(postgres_client: &Client, owner_token: &str) -> Result<(), AppError> {
    let (_, next_expiry) = lease_window(Utc::now());
    let updated_rows = postgres_client
        .execute(
            "UPDATE _atad_migration_lock
             SET expires_at = $1
             WHERE lock_id = $2 AND owner_token = $3",
            &[&next_expiry, &LOCK_ROW_ID, &owner_token],
        )
        .await
        .map_err(|refresh_error| {
            AppError::Unprocessable(format!("failed to refresh migration lock: {refresh_error}"))
        })?;

    if updated_rows == 0 {
        return Err(AppError::Conflict(
            "migration lock was lost after lease expiry".into(),
        ));
    }
    Ok(())
}

pub async fn release(postgres_client: &Client, owner_token: &str) -> Result<(), AppError> {
    postgres_client
        .execute(
            "DELETE FROM _atad_migration_lock WHERE lock_id = $1 AND owner_token = $2",
            &[&LOCK_ROW_ID, &owner_token],
        )
        .await
        .map_err(|release_error| {
            AppError::Unprocessable(format!("failed to release migration lock: {release_error}"))
        })?;
    Ok(())
}

pub async fn is_actively_locked(postgres_client: &Client) -> Result<bool, AppError> {
    let table_exists: bool = postgres_client
        .query_one(
            "SELECT to_regclass('_atad_migration_lock') IS NOT NULL",
            &[],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to inspect lock table: {query_error}"))
        })?
        .get(0);

    if !table_exists {
        return Ok(false);
    }

    let current_time = Utc::now();
    let active_row = postgres_client
        .query_opt(
            "SELECT lock_id FROM _atad_migration_lock WHERE lock_id = $1 AND expires_at > $2",
            &[&LOCK_ROW_ID, &current_time],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to read lock table: {query_error}"))
        })?;

    Ok(active_row.is_some())
}

async fn ensure_lock_table(postgres_client: &Client) -> Result<(), AppError> {
    postgres_client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS _atad_migration_lock (
                lock_id INTEGER PRIMARY KEY,
                owner_token TEXT NOT NULL,
                acquired_at TIMESTAMPTZ NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL
            )",
        )
        .await
        .map_err(|schema_error| {
            AppError::Unprocessable(format!("failed to prepare lock table: {schema_error}"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_window_sets_thirty_second_expiry() {
        let base_time = DateTime::parse_from_rfc3339("2026-12-03T12:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let (acquired_at, expires_at) = lease_window(base_time);

        assert_eq!(acquired_at, base_time);
        assert_eq!(
            expires_at - acquired_at,
            Duration::seconds(LOCK_TTL_SECONDS)
        );
    }

    #[test]
    fn is_expired_treats_lock_as_abandoned_after_thirty_seconds() {
        let base_time = DateTime::parse_from_rfc3339("2026-12-03T12:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let (_, expires_at) = lease_window(base_time);

        assert!(!is_expired(expires_at, base_time + Duration::seconds(29)));
        assert!(is_expired(expires_at, base_time + Duration::seconds(30)));
        assert!(is_expired(expires_at, base_time + Duration::seconds(31)));
    }

    #[test]
    fn next_owner_token_generates_distinct_tokens() {
        let first_token = next_owner_token();
        let second_token = next_owner_token();

        assert!(!first_token.is_empty());
        assert_ne!(first_token, second_token);
    }
}
