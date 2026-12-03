use std::collections::BTreeMap;

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use tokio_postgres::Client;

use crate::db;
use crate::error::AppError;
use crate::lock;
use crate::migration::Migration;
use crate::recovery::{
    self, InterruptedMigrationReport, ObservedState, assess_interrupted, inspect_database_schema,
};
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedRecord {
    pub migration_id: u64,
    pub ordering_key: String,
    pub name: String,
    pub checksum: String,
    pub state: String,
    pub applied_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AppliedMigrationStatus {
    pub id: u64,
    pub ordering_key: String,
    pub name: String,
    pub checksum: String,
    pub applied_checksum: String,
    pub applied_at: Option<String>,
    pub drifted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DriftedMigration {
    pub id: u64,
    pub ordering_key: String,
    pub name: String,
    pub applied_checksum: String,
    pub current_checksum: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DatabaseStatus {
    pub database_id: u64,
    pub applied: Vec<AppliedMigrationStatus>,
    pub pending: Vec<MigrationSummary>,
    pub drifted: Vec<DriftedMigration>,
    pub interrupted: Vec<InterruptedMigrationReport>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RollbackResult {
    pub database_id: u64,
    pub rolled_back: MigrationSummary,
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

pub fn evaluate_status(
    database_id: u64,
    migrations: &[Migration],
    records: &BTreeMap<u64, AppliedRecord>,
    interrupted: &[InterruptedMigrationReport],
) -> DatabaseStatus {
    let sorted = sort_migrations(migrations);
    let mut applied = Vec::new();
    let mut pending = Vec::new();
    let mut drifted = Vec::new();
    let interrupted_map = recovery::interrupted_lookup(interrupted);

    for migration in &sorted {
        match records.get(&migration.id) {
            Some(record) if record.state == "applied" => {
                let is_drifted = record.checksum != migration.checksum;
                if is_drifted {
                    drifted.push(DriftedMigration {
                        id: migration.id,
                        ordering_key: migration.ordering_key.clone(),
                        name: migration.name.clone(),
                        applied_checksum: record.checksum.clone(),
                        current_checksum: migration.checksum.clone(),
                    });
                }
                applied.push(AppliedMigrationStatus {
                    id: migration.id,
                    ordering_key: migration.ordering_key.clone(),
                    name: migration.name.clone(),
                    checksum: migration.checksum.clone(),
                    applied_checksum: record.checksum.clone(),
                    applied_at: record
                        .applied_at
                        .map(|ts| ts.to_rfc3339_opts(SecondsFormat::Secs, true)),
                    drifted: is_drifted,
                });
            }
            _ => {
                let is_partially_applied = interrupted_map
                    .get(&migration.id)
                    .is_some_and(|r| r.observed_state == ObservedState::Partial);
                if !is_partially_applied {
                    pending.push(MigrationSummary::from(migration));
                }
            }
        }
    }

    DatabaseStatus {
        database_id,
        applied,
        pending,
        drifted,
        interrupted: interrupted.to_vec(),
    }
}

pub async fn get_status(
    database: &Database,
    migrations: &[Migration],
) -> Result<DatabaseStatus, AppError> {
    let client = db::connect(&database.dsn).await?;
    let mut records = load_applied_records(&client, false).await?;
    let interrupted = reconcile_interrupted(&client, migrations, &mut records, true).await?;
    Ok(evaluate_status(
        database.id,
        migrations,
        &records,
        &interrupted,
    ))
}

fn ensure_no_drift(status: &DatabaseStatus) -> Result<(), AppError> {
    if let Some(first_drift) = status.drifted.first() {
        return Err(AppError::Conflict(format!(
            "migration {} ({}) has drifted since it was applied",
            first_drift.id, first_drift.name
        )));
    }
    Ok(())
}

fn ensure_no_interrupted_partial(
    interrupted: &[InterruptedMigrationReport],
) -> Result<(), AppError> {
    if let Some(partial) = interrupted
        .iter()
        .find(|r| r.observed_state == ObservedState::Partial)
    {
        return Err(AppError::Conflict(partial.message.clone()));
    }
    Ok(())
}

pub async fn apply_migrations(
    database: &Database,
    migrations: &[Migration],
    dry_run: bool,
) -> Result<ApplyResult, AppError> {
    let client = db::connect(&database.dsn).await?;

    if dry_run {
        let mut records = load_applied_records(&client, false).await?;
        let interrupted = reconcile_interrupted(&client, migrations, &mut records, false).await?;
        ensure_no_interrupted_partial(&interrupted)?;
        let status = evaluate_status(database.id, migrations, &records, &interrupted);
        ensure_no_drift(&status)?;

        return Ok(ApplyResult {
            database_id: database.id,
            dry_run: true,
            applied: Vec::new(),
            pending: status.pending,
        });
    }

    let owner_token = lock::acquire(&client).await?;
    let outcome = apply_locked(&client, database, migrations, &owner_token).await;
    let _ = lock::release(&client, &owner_token).await;
    outcome
}

async fn apply_locked(
    client: &Client,
    database: &Database,
    migrations: &[Migration],
    owner_token: &str,
) -> Result<ApplyResult, AppError> {
    let mut records = load_applied_records(client, true).await?;
    let interrupted = reconcile_interrupted(client, migrations, &mut records, true).await?;
    ensure_no_interrupted_partial(&interrupted)?;
    let status = evaluate_status(database.id, migrations, &records, &interrupted);
    ensure_no_drift(&status)?;

    let pending_ids: BTreeMap<u64, ()> = status.pending.iter().map(|m| (m.id, ())).collect();
    let pending_migrations: Vec<Migration> = sort_migrations(migrations)
        .into_iter()
        .filter(|m| pending_ids.contains_key(&m.id))
        .collect();

    let mut applied = Vec::new();
    for migration in &pending_migrations {
        lock::refresh(client, owner_token).await?;

        upsert_migration_record(client, migration, "applying", None).await?;

        client.batch_execute(&migration.up).await.map_err(|e| {
            AppError::Unprocessable(format!(
                "migration {} ({}) failed: {e}",
                migration.id, migration.name
            ))
        })?;

        let now = Utc::now();
        upsert_migration_record(client, migration, "applied", Some(now)).await?;

        applied.push(MigrationSummary::from(migration));
    }

    Ok(ApplyResult {
        database_id: database.id,
        dry_run: false,
        applied,
        pending: Vec::new(),
    })
}

async fn reconcile_interrupted(
    client: &Client,
    migrations: &[Migration],
    records: &mut BTreeMap<u64, AppliedRecord>,
    repair_bookkeeping: bool,
) -> Result<Vec<InterruptedMigrationReport>, AppError> {
    let applying_ids: Vec<u64> = records
        .values()
        .filter(|r| r.state == "applying")
        .map(|r| r.migration_id)
        .collect();

    if applying_ids.is_empty() {
        return Ok(Vec::new());
    }

    let schema = inspect_database_schema(client).await?;
    let mut reports = Vec::new();

    for id in applying_ids {
        let Some(migration) = migrations.iter().find(|m| m.id == id) else {
            continue;
        };
        let mut report = assess_interrupted(migration, "applying", &schema);
        if report.observed_state == ObservedState::Applied
            && let Some(record) = records.get_mut(&id)
        {
            let now = Utc::now();
            if repair_bookkeeping {
                upsert_migration_record_with_checksum(
                    client,
                    migration,
                    &record.checksum,
                    "applied",
                    Some(now),
                )
                .await?;
                report.repaired = true;
            }
            record.state = "applied".into();
            record.applied_at = Some(now);
        }
        reports.push(report);
    }

    Ok(reports)
}

async fn upsert_migration_record(
    client: &Client,
    migration: &Migration,
    state: &str,
    applied_at: Option<DateTime<Utc>>,
) -> Result<(), AppError> {
    upsert_migration_record_with_checksum(client, migration, &migration.checksum, state, applied_at)
        .await
}

async fn upsert_migration_record_with_checksum(
    client: &Client,
    migration: &Migration,
    checksum: &str,
    state: &str,
    applied_at: Option<DateTime<Utc>>,
) -> Result<(), AppError> {
    let migration_id = i64::try_from(migration.id)
        .map_err(|_| AppError::Validation("migration id out of range".into()))?;
    client
        .execute(
            "INSERT INTO _atad_migrations (migration_id, ordering_key, name, checksum, state, applied_at)
             VALUES ($1, $2, $3, $4, $5, $6)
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
                &checksum,
                &state,
                &applied_at,
            ],
        )
        .await
        .map_err(|e| {
            AppError::Unprocessable(format!(
                "failed to record migration {} ({}): {e}",
                migration.id, migration.name
            ))
        })?;
    Ok(())
}

pub fn select_rollback_target<'a>(
    migrations: &'a [Migration],
    records: &BTreeMap<u64, AppliedRecord>,
) -> Result<&'a Migration, AppError> {
    let latest = records
        .values()
        .filter(|r| r.state == "applied")
        .max_by(|a, b| {
            a.applied_at
                .cmp(&b.applied_at)
                .then_with(|| a.ordering_key.cmp(&b.ordering_key))
                .then_with(|| a.migration_id.cmp(&b.migration_id))
        })
        .ok_or_else(|| AppError::Unprocessable("no applied migrations to roll back".into()))?;

    migrations
        .iter()
        .find(|m| m.id == latest.migration_id)
        .ok_or_else(|| AppError::NotFound(format!("migration {} not found", latest.migration_id)))
}

pub async fn rollback_last_migration(
    database: &Database,
    migrations: &[Migration],
) -> Result<RollbackResult, AppError> {
    let client = db::connect(&database.dsn).await?;
    let owner_token = lock::acquire(&client).await?;
    let outcome = rollback_locked(&client, database, migrations).await;
    let _ = lock::release(&client, &owner_token).await;
    outcome
}

async fn rollback_locked(
    client: &Client,
    database: &Database,
    migrations: &[Migration],
) -> Result<RollbackResult, AppError> {
    let records = load_applied_records(client, false).await?;
    let target = select_rollback_target(migrations, &records)?;

    client.batch_execute(&target.down).await.map_err(|e| {
        AppError::Unprocessable(format!(
            "rollback of migration {} ({}) failed: {e}",
            target.id, target.name
        ))
    })?;

    let migration_id = i64::try_from(target.id)
        .map_err(|_| AppError::Validation("migration id out of range".into()))?;
    client
        .execute(
            "DELETE FROM _atad_migrations WHERE migration_id = $1",
            &[&migration_id],
        )
        .await
        .map_err(|e| {
            AppError::Unprocessable(format!(
                "failed to remove bookkeeping for migration {} ({}): {e}",
                target.id, target.name
            ))
        })?;

    Ok(RollbackResult {
        database_id: database.id,
        rolled_back: MigrationSummary::from(target),
    })
}

async fn load_applied_records(
    client: &Client,
    create_if_missing: bool,
) -> Result<BTreeMap<u64, AppliedRecord>, AppError> {
    if create_if_missing {
        ensure_bookkeeping_table(client).await?;
    } else if !bookkeeping_table_exists(client).await? {
        return Ok(BTreeMap::new());
    }

    let rows = client
        .query(
            "SELECT migration_id, ordering_key, name, checksum, state, applied_at
             FROM _atad_migrations",
            &[],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to read bookkeeping table: {e}")))?;

    let mut records = BTreeMap::new();
    for row in rows {
        let raw_id: i64 = row.get(0);
        if let Ok(id) = u64::try_from(raw_id) {
            records.insert(
                id,
                AppliedRecord {
                    migration_id: id,
                    ordering_key: row.get(1),
                    name: row.get(2),
                    checksum: row.get(3),
                    state: row.get(4),
                    applied_at: row.get(5),
                },
            );
        }
    }
    Ok(records)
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
    fn evaluate_status_reports_applied_pending_and_drift() {
        let mut m1 = sample_migration(1, "20261201-000001", "create_users");
        m1.checksum = "edited-sum".into();
        let m2 = sample_migration(2, "20261201-000002", "create_posts");
        let migrations = vec![m1, m2];

        let applied_at = DateTime::parse_from_rfc3339("2026-12-02T10:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let mut records = BTreeMap::new();
        records.insert(
            1,
            AppliedRecord {
                migration_id: 1,
                ordering_key: "20261201-000001".into(),
                name: "create_users".into(),
                checksum: "original-sum".into(),
                state: "applied".into(),
                applied_at: Some(applied_at),
            },
        );

        let status = evaluate_status(1, &migrations, &records, &[]);

        assert_eq!(status.applied.len(), 1);
        assert_eq!(status.applied[0].id, 1);
        assert!(status.applied[0].drifted);
        assert_eq!(
            status.applied[0].applied_at.as_deref(),
            Some("2026-12-02T10:00:00Z")
        );

        assert_eq!(status.pending.len(), 1);
        assert_eq!(status.pending[0].id, 2);

        assert_eq!(status.drifted.len(), 1);
        assert_eq!(status.drifted[0].applied_checksum, "original-sum");
        assert_eq!(status.drifted[0].current_checksum, "edited-sum");
    }

    #[test]
    fn select_rollback_target_picks_most_recently_applied_migration() {
        let m1 = sample_migration(1, "20261201-000001", "create_users");
        let m2 = sample_migration(2, "20261201-000002", "create_posts");
        let migrations = vec![m1, m2];

        let t1 = DateTime::parse_from_rfc3339("2026-12-02T10:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let t2 = DateTime::parse_from_rfc3339("2026-12-02T10:01:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);

        let mut records = BTreeMap::new();
        records.insert(
            1,
            AppliedRecord {
                migration_id: 1,
                ordering_key: "20261201-000001".into(),
                name: "create_users".into(),
                checksum: "sum-1".into(),
                state: "applied".into(),
                applied_at: Some(t1),
            },
        );
        records.insert(
            2,
            AppliedRecord {
                migration_id: 2,
                ordering_key: "20261201-000002".into(),
                name: "create_posts".into(),
                checksum: "sum-2".into(),
                state: "applied".into(),
                applied_at: Some(t2),
            },
        );

        let target =
            select_rollback_target(&migrations, &records).expect("rollback target should be found");
        assert_eq!(target.id, 2);
    }

    #[test]
    fn select_rollback_target_returns_unprocessable_when_none_applied() {
        let migrations = vec![sample_migration(1, "20261201-000001", "create_users")];
        let records = BTreeMap::new();

        let err =
            select_rollback_target(&migrations, &records).expect_err("empty history should fail");
        assert!(matches!(err, AppError::Unprocessable(_)));
    }
}
