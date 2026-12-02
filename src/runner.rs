use std::collections::HashSet;

use chrono::Utc;
use serde::Serialize;
use tokio_postgres::Client;

use crate::db;
use crate::error::AppError;
use crate::migration::Migration;
use crate::state::Database;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MigrationSummary {
    pub id: u64,
    pub ordering_key: String,
    pub name: String,
    pub checksum: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ApplyResult {
    pub database_id: u64,
    pub dry_run: bool,
    pub applied: Vec<MigrationSummary>,
    pub pending: Vec<MigrationSummary>,
}

impl From<&Migration> for MigrationSummary {
    fn from(m: &Migration) -> Self {
        Self {
            id: m.id,
            ordering_key: m.ordering_key.clone(),
            name: m.name.clone(),
            checksum: m.checksum.clone(),
        }
    }
}

pub fn sort_migrations(migrations: &[Migration]) -> Vec<Migration> {
    let mut sorted = migrations.to_vec();
    sorted.sort_by(|a, b| {
        a.ordering_key
            .cmp(&b.ordering_key)
            .then_with(|| a.id.cmp(&b.id))
    });
    sorted
}

pub fn plan_pending_migrations(
    migrations: &[Migration],
    applied_ids: &HashSet<u64>,
) -> Vec<Migration> {
    sort_migrations(migrations)
        .into_iter()
        .filter(|m| !applied_ids.contains(&m.id))
        .collect()
}

pub async fn apply_migrations(
    database: &Database,
    migrations: &[Migration],
    dry_run: bool,
) -> Result<ApplyResult, AppError> {
    let client = db::connect(&database.dsn).await?;
    let applied_ids = load_applied_ids(&client, !dry_run).await?;
    let pending_migrations = plan_pending_migrations(migrations, &applied_ids);

    if dry_run {
        return Ok(ApplyResult {
            database_id: database.id,
            dry_run: true,
            applied: Vec::new(),
            pending: pending_migrations
                .iter()
                .map(MigrationSummary::from)
                .collect(),
        });
    }

    let mut applied = Vec::new();
    for migration in &pending_migrations {
        client.batch_execute(&migration.up).await.map_err(|e| {
            AppError::Unprocessable(format!(
                "migration {} ({}) failed: {e}",
                migration.id, migration.name
            ))
        })?;

        let now = Utc::now();
        let migration_id = i64::try_from(migration.id)
            .map_err(|_| AppError::Validation("migration id out of range".into()))?;
        client
            .execute(
                "INSERT INTO _atad_migrations (migration_id, ordering_key, name, checksum, state, applied_at)
                 VALUES ($1, $2, $3, $4, 'applied', $5)
                 ON CONFLICT (migration_id) DO UPDATE SET
                    ordering_key = EXCLUDED.ordering_key,
                    name = EXCLUDED.name,
                    checksum = EXCLUDED.checksum,
                    state = EXCLUDED.state,
                    applied_at = EXCLUDED.applied_at",
                &[
                    &migration_id,
                    &migration.ordering_key,
                    &migration.name,
                    &migration.checksum,
                    &now,
                ],
            )
            .await
            .map_err(|e| {
                AppError::Unprocessable(format!(
                    "failed to record migration {} ({}): {e}",
                    migration.id, migration.name
                ))
            })?;

        applied.push(MigrationSummary::from(migration));
    }

    Ok(ApplyResult {
        database_id: database.id,
        dry_run: false,
        applied,
        pending: Vec::new(),
    })
}

async fn load_applied_ids(
    client: &Client,
    create_if_missing: bool,
) -> Result<HashSet<u64>, AppError> {
    if create_if_missing {
        ensure_bookkeeping_table(client).await?;
    } else if !bookkeeping_table_exists(client).await? {
        return Ok(HashSet::new());
    }

    let rows = client
        .query(
            "SELECT migration_id FROM _atad_migrations WHERE state = 'applied'",
            &[],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to read bookkeeping table: {e}")))?;

    let mut ids = HashSet::new();
    for row in rows {
        let raw_id: i64 = row.get(0);
        if let Ok(id) = u64::try_from(raw_id) {
            ids.insert(id);
        }
    }
    Ok(ids)
}

async fn bookkeeping_table_exists(client: &Client) -> Result<bool, AppError> {
    let row = client
        .query_one("SELECT to_regclass('_atad_migrations') IS NOT NULL", &[])
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to inspect database schema: {e}")))?;
    Ok(row.get(0))
}

async fn ensure_bookkeeping_table(client: &Client) -> Result<(), AppError> {
    client
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS _atad_migrations (
                migration_id BIGINT PRIMARY KEY,
                ordering_key TEXT NOT NULL,
                name TEXT NOT NULL,
                checksum TEXT NOT NULL,
                state TEXT NOT NULL,
                applied_at TIMESTAMPTZ
            )",
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to prepare bookkeeping table: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_migration(id: u64, ordering_key: &str, name: &str) -> Migration {
        Migration {
            id,
            ordering_key: ordering_key.into(),
            name: name.into(),
            up: "SELECT 1;".into(),
            down: "SELECT 1;".into(),
            checksum: format!("sum-{id}"),
        }
    }

    #[test]
    fn sort_migrations_orders_by_key_then_ascending_id() {
        let input = vec![
            sample_migration(3, "20261202-000001", "third"),
            sample_migration(2, "20261202-000001", "tie_second"),
            sample_migration(1, "20261201-000001", "first"),
        ];

        let sorted = sort_migrations(&input);
        let ids: Vec<u64> = sorted.into_iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn plan_pending_migrations_skips_applied_ids() {
        let migrations = vec![
            sample_migration(1, "20261201-000001", "create_users"),
            sample_migration(2, "20261201-000002", "create_posts"),
            sample_migration(3, "20261202-000003", "add_index"),
        ];
        let applied = HashSet::from([1]);

        let pending = plan_pending_migrations(&migrations, &applied);
        let ids: Vec<u64> = pending.into_iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![2, 3]);
    }
}
