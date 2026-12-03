use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Duration, Utc};
use tokio_postgres::Client;

use crate::error::AppError;

pub const LOCK_TTL_SECONDS: i64 = 30;
const LOCK_ROW_ID: i32 = 1;

static NEXT_TOKEN_ID: AtomicU64 = AtomicU64::new(1);

pub fn next_owner_token() -> String {
    let seq = NEXT_TOKEN_ID.fetch_add(1, Ordering::Relaxed);
    let nanos = Utc::now().timestamp_nanos_opt().unwrap_or(0);
    format!("{nanos}-{seq}")
}

pub fn lease_window(now: DateTime<Utc>) -> (DateTime<Utc>, DateTime<Utc>) {
    (now, now + Duration::seconds(LOCK_TTL_SECONDS))
}

#[cfg(test)]
pub fn is_expired(expires_at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    expires_at <= now
}

pub async fn acquire(client: &Client) -> Result<String, AppError> {
    ensure_lock_table(client).await?;

    let token = next_owner_token();
    let (acquired_at, expires_at) = lease_window(Utc::now());

    let row = client
        .query_opt(
            "INSERT INTO _atad_migration_lock (lock_id, owner_token, acquired_at, expires_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (lock_id) DO UPDATE SET
                owner_token = EXCLUDED.owner_token,
                acquired_at = EXCLUDED.acquired_at,
                expires_at = EXCLUDED.expires_at
             WHERE _atad_migration_lock.expires_at <= $3
             RETURNING lock_id",
            &[&LOCK_ROW_ID, &token, &acquired_at, &expires_at],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to acquire migration lock: {e}")))?;

    if row.is_none() {
        return Err(AppError::Conflict(
            "another migration operation is already in progress".into(),
        ));
    }

    Ok(token)
}

pub async fn refresh(client: &Client, token: &str) -> Result<(), AppError> {
    let (_, expires_at) = lease_window(Utc::now());
    let updated = client
        .execute(
            "UPDATE _atad_migration_lock
             SET expires_at = $1
             WHERE lock_id = $2 AND owner_token = $3",
            &[&expires_at, &LOCK_ROW_ID, &token],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to refresh migration lock: {e}")))?;

    if updated == 0 {
        return Err(AppError::Conflict(
            "migration lock was lost after lease expiry".into(),
        ));
    }
    Ok(())
}

pub async fn release(client: &Client, token: &str) -> Result<(), AppError> {
    client
        .execute(
            "DELETE FROM _atad_migration_lock WHERE lock_id = $1 AND owner_token = $2",
            &[&LOCK_ROW_ID, &token],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to release migration lock: {e}")))?;
    Ok(())
}

async fn ensure_lock_table(client: &Client) -> Result<(), AppError> {
    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS _atad_migration_lock (
                lock_id INTEGER PRIMARY KEY,
                owner_token TEXT NOT NULL,
                acquired_at TIMESTAMPTZ NOT NULL,
                expires_at TIMESTAMPTZ NOT NULL
            )",
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to prepare lock table: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_window_sets_thirty_second_expiry() {
        let now = DateTime::parse_from_rfc3339("2026-12-03T12:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let (acquired, expires) = lease_window(now);

        assert_eq!(acquired, now);
        assert_eq!(expires - acquired, Duration::seconds(LOCK_TTL_SECONDS));
    }

    #[test]
    fn is_expired_treats_lock_as_abandoned_after_thirty_seconds() {
        let now = DateTime::parse_from_rfc3339("2026-12-03T12:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let (_, expires) = lease_window(now);

        assert!(!is_expired(expires, now + Duration::seconds(29)));
        assert!(is_expired(expires, now + Duration::seconds(30)));
        assert!(is_expired(expires, now + Duration::seconds(31)));
    }

    #[test]
    fn next_owner_token_generates_distinct_tokens() {
        let a = next_owner_token();
        let b = next_owner_token();

        assert!(!a.is_empty());
        assert_ne!(a, b);
    }
}
