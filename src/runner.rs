use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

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
    fn from(migration: &Migration) -> Self {
        Self {
            id: migration.id,
            ordering_key: migration.ordering_key.clone(),
            name: migration.name.clone(),
            checksum: migration.checksum.clone(),
        }
    }
}

pub fn sort_migrations(migrations: &[Migration]) -> Vec<Migration> {
    let mut sorted_migrations = migrations.to_vec();
    sorted_migrations.sort_by(|left_migration, right_migration| {
        left_migration
            .ordering_key
            .cmp(&right_migration.ordering_key)
            .then_with(|| left_migration.id.cmp(&right_migration.id))
    });
    sorted_migrations
}

pub fn evaluate_status(
    database_id: u64,
    migrations: &[Migration],
    applied_records: &BTreeMap<u64, AppliedRecord>,
    interrupted_reports: &[InterruptedMigrationReport],
) -> DatabaseStatus {
    let sorted_migrations = sort_migrations(migrations);
    let interrupted_map = recovery::interrupted_lookup(interrupted_reports);
    let mut applied_list = Vec::new();
    let mut pending_list = Vec::new();
    let mut drifted_list = Vec::new();

    for migration in &sorted_migrations {
        match applied_records.get(&migration.id) {
            Some(applied_record) if applied_record.state == "applied" => {
                if let Some(drifted_entry) = build_drifted_migration(migration, applied_record) {
                    drifted_list.push(drifted_entry);
                }
                applied_list.push(build_applied_status(migration, applied_record));
            }
            _ if !is_partially_applied(&interrupted_map, migration.id) => {
                pending_list.push(MigrationSummary::from(migration));
            }
            _ => {}
        }
    }

    DatabaseStatus {
        database_id,
        applied: applied_list,
        pending: pending_list,
        drifted: drifted_list,
        interrupted: interrupted_reports.to_vec(),
    }
}

fn build_drifted_migration(
    migration: &Migration,
    applied_record: &AppliedRecord,
) -> Option<DriftedMigration> {
    if applied_record.checksum == migration.checksum {
        return None;
    }
    Some(DriftedMigration {
        id: migration.id,
        ordering_key: migration.ordering_key.clone(),
        name: migration.name.clone(),
        applied_checksum: applied_record.checksum.clone(),
        current_checksum: migration.checksum.clone(),
    })
}

fn build_applied_status(
    migration: &Migration,
    applied_record: &AppliedRecord,
) -> AppliedMigrationStatus {
    AppliedMigrationStatus {
        id: migration.id,
        ordering_key: migration.ordering_key.clone(),
        name: migration.name.clone(),
        checksum: migration.checksum.clone(),
        applied_checksum: applied_record.checksum.clone(),
        applied_at: applied_record
            .applied_at
            .map(|applied_timestamp| applied_timestamp.to_rfc3339_opts(SecondsFormat::Secs, true)),
        drifted: applied_record.checksum != migration.checksum,
    }
}

fn is_partially_applied(
    interrupted_map: &BTreeMap<u64, InterruptedMigrationReport>,
    migration_id: u64,
) -> bool {
    interrupted_map
        .get(&migration_id)
        .is_some_and(|report| report.observed_state == ObservedState::Partial)
}

pub async fn get_status(
    target_database: &Database,
    migrations: &[Migration],
) -> Result<DatabaseStatus, AppError> {
    let postgres_client = db::connect(&target_database.dsn).await?;
    let mut applied_records = load_applied_records(&postgres_client, false).await?;
    let interrupted_reports = reconcile_interrupted(
        &postgres_client,
        migrations,
        &mut applied_records,
        true,
        true,
    )
    .await?;

    Ok(evaluate_status(
        target_database.id,
        migrations,
        &applied_records,
        &interrupted_reports,
    ))
}

fn ensure_no_drift(database_status: &DatabaseStatus) -> Result<(), AppError> {
    if let Some(drifted_migration) = database_status.drifted.first() {
        return Err(AppError::Conflict(format!(
            "migration {} ({}) has drifted since it was applied",
            drifted_migration.id, drifted_migration.name
        )));
    }
    Ok(())
}

fn ensure_no_interrupted_partial(
    interrupted_reports: &[InterruptedMigrationReport],
) -> Result<(), AppError> {
    if let Some(partial_report) = interrupted_reports
        .iter()
        .find(|report| report.observed_state == ObservedState::Partial)
    {
        return Err(AppError::Conflict(partial_report.message.clone()));
    }
    Ok(())
}

pub async fn apply_migrations(
    target_database: &Database,
    migrations: &[Migration],
    dry_run: bool,
) -> Result<ApplyResult, AppError> {
    let postgres_client = db::connect(&target_database.dsn).await?;

    if dry_run {
        return preview_apply(&postgres_client, target_database, migrations).await;
    }

    let owner_token = lock::acquire(&postgres_client).await?;
    let apply_outcome =
        apply_locked(&postgres_client, target_database, migrations, &owner_token).await;
    let _ = lock::release(&postgres_client, &owner_token).await;
    apply_outcome
}

async fn preview_apply(
    postgres_client: &Client,
    target_database: &Database,
    migrations: &[Migration],
) -> Result<ApplyResult, AppError> {
    let mut applied_records = load_applied_records(postgres_client, false).await?;
    let interrupted_reports = reconcile_interrupted(
        postgres_client,
        migrations,
        &mut applied_records,
        false,
        true,
    )
    .await?;
    ensure_no_interrupted_partial(&interrupted_reports)?;
    let database_status = evaluate_status(
        target_database.id,
        migrations,
        &applied_records,
        &interrupted_reports,
    );
    ensure_no_drift(&database_status)?;

    Ok(ApplyResult {
        database_id: target_database.id,
        dry_run: true,
        applied: Vec::new(),
        pending: database_status.pending,
    })
}

async fn apply_locked(
    postgres_client: &Client,
    target_database: &Database,
    migrations: &[Migration],
    owner_token: &str,
) -> Result<ApplyResult, AppError> {
    let mut applied_records = load_applied_records(postgres_client, true).await?;
    let interrupted_reports = reconcile_interrupted(
        postgres_client,
        migrations,
        &mut applied_records,
        true,
        false,
    )
    .await?;
    ensure_no_interrupted_partial(&interrupted_reports)?;
    let database_status = evaluate_status(
        target_database.id,
        migrations,
        &applied_records,
        &interrupted_reports,
    );
    ensure_no_drift(&database_status)?;

    let pending_migrations = collect_pending_migrations(migrations, &database_status.pending);
    let mut applied_summaries = Vec::new();

    for pending_migration in &pending_migrations {
        let applied_summary =
            execute_single_migration(postgres_client, pending_migration, owner_token).await?;
        applied_summaries.push(applied_summary);
    }

    Ok(ApplyResult {
        database_id: target_database.id,
        dry_run: false,
        applied: applied_summaries,
        pending: Vec::new(),
    })
}

fn collect_pending_migrations(
    migrations: &[Migration],
    pending_summaries: &[MigrationSummary],
) -> Vec<Migration> {
    let pending_ids: BTreeMap<u64, ()> = pending_summaries
        .iter()
        .map(|summary| (summary.id, ()))
        .collect();
    sort_migrations(migrations)
        .into_iter()
        .filter(|migration| pending_ids.contains_key(&migration.id))
        .collect()
}

async fn execute_single_migration(
    postgres_client: &Client,
    pending_migration: &Migration,
    owner_token: &str,
) -> Result<MigrationSummary, AppError> {
    lock::refresh(postgres_client, owner_token).await?;
    upsert_migration_record(postgres_client, pending_migration, "applying", None).await?;

    postgres_client
        .batch_execute(&pending_migration.up)
        .await
        .map_err(|sql_error| {
            AppError::Unprocessable(format!(
                "migration {} ({}) failed: {sql_error}",
                pending_migration.id, pending_migration.name
            ))
        })?;

    upsert_migration_record(
        postgres_client,
        pending_migration,
        "applied",
        Some(Utc::now()),
    )
    .await?;

    Ok(MigrationSummary::from(pending_migration))
}

async fn reconcile_interrupted(
    postgres_client: &Client,
    migrations: &[Migration],
    applied_records: &mut BTreeMap<u64, AppliedRecord>,
    repair_bookkeeping: bool,
    skip_if_actively_locked: bool,
) -> Result<Vec<InterruptedMigrationReport>, AppError> {
    let applying_ids: Vec<u64> = applied_records
        .values()
        .filter(|applied_record| applied_record.state == "applying")
        .map(|applied_record| applied_record.migration_id)
        .collect();

    if applying_ids.is_empty() {
        return Ok(Vec::new());
    }

    if skip_if_actively_locked && lock::is_actively_locked(postgres_client).await? {
        return Ok(Vec::new());
    }

    let observed_schema = inspect_database_schema(postgres_client).await?;
    let mut interrupted_reports = Vec::new();

    for migration_id in applying_ids {
        let Some(migration) = migrations
            .iter()
            .find(|candidate| candidate.id == migration_id)
        else {
            continue;
        };

        let mut interrupted_report = assess_interrupted(migration, "applying", &observed_schema);
        if interrupted_report.observed_state == ObservedState::Applied
            && let Some(applied_record) = applied_records.get_mut(&migration_id)
        {
            repair_interrupted_record(
                postgres_client,
                migration,
                applied_record,
                &mut interrupted_report,
                repair_bookkeeping,
            )
            .await?;
        }
        interrupted_reports.push(interrupted_report);
    }

    Ok(interrupted_reports)
}

async fn repair_interrupted_record(
    postgres_client: &Client,
    migration: &Migration,
    applied_record: &mut AppliedRecord,
    interrupted_report: &mut InterruptedMigrationReport,
    repair_bookkeeping: bool,
) -> Result<(), AppError> {
    let repaired_time = Utc::now();
    if repair_bookkeeping {
        upsert_migration_record_with_checksum(
            postgres_client,
            migration,
            &applied_record.checksum,
            "applied",
            Some(repaired_time),
        )
        .await?;
        interrupted_report.repaired = true;
    }
    applied_record.state = "applied".into();
    applied_record.applied_at = Some(repaired_time);
    Ok(())
}

fn to_postgres_id(migration_id: u64) -> Result<i64, AppError> {
    i64::try_from(migration_id)
        .map_err(|_| AppError::Validation("migration id out of range".into()))
}

async fn upsert_migration_record(
    postgres_client: &Client,
    migration: &Migration,
    record_state: &str,
    applied_at: Option<DateTime<Utc>>,
) -> Result<(), AppError> {
    upsert_migration_record_with_checksum(
        postgres_client,
        migration,
        &migration.checksum,
        record_state,
        applied_at,
    )
    .await
}

async fn upsert_migration_record_with_checksum(
    postgres_client: &Client,
    migration: &Migration,
    stored_checksum: &str,
    record_state: &str,
    applied_at: Option<DateTime<Utc>>,
) -> Result<(), AppError> {
    let pg_migration_id = to_postgres_id(migration.id)?;
    postgres_client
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
                &pg_migration_id,
                &migration.ordering_key,
                &migration.name,
                &stored_checksum,
                &record_state,
                &applied_at,
            ],
        )
        .await
        .map_err(|bookkeeping_error| {
            AppError::Unprocessable(format!(
                "failed to record migration {} ({}): {bookkeeping_error}",
                migration.id, migration.name
            ))
        })?;
    Ok(())
}

pub fn select_rollback_target<'a>(
    migrations: &'a [Migration],
    applied_records: &BTreeMap<u64, AppliedRecord>,
) -> Result<&'a Migration, AppError> {
    let latest_record = applied_records
        .values()
        .filter(|applied_record| applied_record.state == "applied")
        .max_by(|left_record, right_record| {
            left_record
                .applied_at
                .cmp(&right_record.applied_at)
                .then_with(|| left_record.ordering_key.cmp(&right_record.ordering_key))
                .then_with(|| left_record.migration_id.cmp(&right_record.migration_id))
        })
        .ok_or_else(|| AppError::Unprocessable("no applied migrations to roll back".into()))?;

    migrations
        .iter()
        .find(|migration| migration.id == latest_record.migration_id)
        .ok_or_else(|| {
            AppError::NotFound(format!(
                "migration {} not found",
                latest_record.migration_id
            ))
        })
}

pub async fn rollback_last_migration(
    target_database: &Database,
    migrations: &[Migration],
) -> Result<RollbackResult, AppError> {
    let postgres_client = db::connect(&target_database.dsn).await?;
    let owner_token = lock::acquire(&postgres_client).await?;
    let rollback_outcome = rollback_locked(&postgres_client, target_database, migrations).await;
    let _ = lock::release(&postgres_client, &owner_token).await;
    rollback_outcome
}

async fn rollback_locked(
    postgres_client: &Client,
    target_database: &Database,
    migrations: &[Migration],
) -> Result<RollbackResult, AppError> {
    let applied_records = load_applied_records(postgres_client, false).await?;
    let rollback_target = select_rollback_target(migrations, &applied_records)?;

    postgres_client
        .batch_execute(&rollback_target.down)
        .await
        .map_err(|sql_error| {
            AppError::Unprocessable(format!(
                "rollback of migration {} ({}) failed: {sql_error}",
                rollback_target.id, rollback_target.name
            ))
        })?;

    let pg_migration_id = to_postgres_id(rollback_target.id)?;
    postgres_client
        .execute(
            "DELETE FROM _atad_migrations WHERE migration_id = $1",
            &[&pg_migration_id],
        )
        .await
        .map_err(|bookkeeping_error| {
            AppError::Unprocessable(format!(
                "failed to remove bookkeeping for migration {} ({}): {bookkeeping_error}",
                rollback_target.id, rollback_target.name
            ))
        })?;

    Ok(RollbackResult {
        database_id: target_database.id,
        rolled_back: MigrationSummary::from(rollback_target),
    })
}

pub async fn reset_databases(registered_databases: &[Database], migrations: &[Migration]) {
    let mut visited_dsns = HashSet::new();
    for target_database in registered_databases {
        if !visited_dsns.insert(target_database.dsn.clone()) {
            continue;
        }
        let _ = tokio::time::timeout(
            Duration::from_millis(500),
            reset_single_database(&target_database.dsn, migrations),
        )
        .await;
    }
}

async fn reset_single_database(
    database_dsn: &str,
    migrations: &[Migration],
) -> Result<(), AppError> {
    let postgres_client = db::connect(database_dsn).await?;
    if !bookkeeping_table_exists(&postgres_client).await? {
        let _ = postgres_client
            .batch_execute("DROP TABLE IF EXISTS _atad_migration_lock")
            .await;
        return Ok(());
    }

    let applied_records = load_applied_records(&postgres_client, false).await?;
    let mut applied_list: Vec<&AppliedRecord> = applied_records
        .values()
        .filter(|applied_record| applied_record.state == "applied")
        .collect();
    applied_list.sort_by(|left_record, right_record| {
        right_record
            .applied_at
            .cmp(&left_record.applied_at)
            .then_with(|| right_record.ordering_key.cmp(&left_record.ordering_key))
            .then_with(|| right_record.migration_id.cmp(&left_record.migration_id))
    });

    for applied_record in applied_list {
        if let Some(migration) = migrations
            .iter()
            .find(|candidate| candidate.id == applied_record.migration_id)
        {
            let _ = postgres_client.batch_execute(&migration.down).await;
        }
    }

    let _ = postgres_client
        .batch_execute("DROP TABLE IF EXISTS _atad_migrations, _atad_migration_lock")
        .await;
    Ok(())
}

async fn load_applied_records(
    postgres_client: &Client,
    create_if_missing: bool,
) -> Result<BTreeMap<u64, AppliedRecord>, AppError> {
    if create_if_missing {
        ensure_bookkeeping_table(postgres_client).await?;
    } else if !bookkeeping_table_exists(postgres_client).await? {
        return Ok(BTreeMap::new());
    }

    let bookkeeping_rows = postgres_client
        .query(
            "SELECT migration_id, ordering_key, name, checksum, state, applied_at
             FROM _atad_migrations",
            &[],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to read bookkeeping table: {query_error}"))
        })?;

    let mut applied_records = BTreeMap::new();
    for bookkeeping_row in bookkeeping_rows {
        let raw_migration_id: i64 = bookkeeping_row.get(0);
        if let Ok(migration_id) = u64::try_from(raw_migration_id) {
            applied_records.insert(
                migration_id,
                AppliedRecord {
                    migration_id,
                    ordering_key: bookkeeping_row.get(1),
                    name: bookkeeping_row.get(2),
                    checksum: bookkeeping_row.get(3),
                    state: bookkeeping_row.get(4),
                    applied_at: bookkeeping_row.get(5),
                },
            );
        }
    }
    Ok(applied_records)
}

async fn bookkeeping_table_exists(postgres_client: &Client) -> Result<bool, AppError> {
    let exists_row = postgres_client
        .query_one("SELECT to_regclass('_atad_migrations') IS NOT NULL", &[])
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to inspect database schema: {query_error}"))
        })?;
    Ok(exists_row.get(0))
}

async fn ensure_bookkeeping_table(postgres_client: &Client) -> Result<(), AppError> {
    postgres_client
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
        .map_err(|schema_error| {
            AppError::Unprocessable(format!(
                "failed to prepare bookkeeping table: {schema_error}"
            ))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_migration(migration_id: u64, ordering_key: &str, name: &str) -> Migration {
        Migration {
            id: migration_id,
            ordering_key: ordering_key.into(),
            name: name.into(),
            up: "SELECT 1;".into(),
            down: "SELECT 1;".into(),
            checksum: format!("sum-{migration_id}"),
        }
    }

    #[test]
    fn sort_migrations_orders_by_key_then_ascending_id() {
        let unsorted_migrations = vec![
            sample_migration(3, "20261202-000001", "third"),
            sample_migration(2, "20261202-000001", "tie_second"),
            sample_migration(1, "20261201-000001", "first"),
        ];

        let sorted_migrations = sort_migrations(&unsorted_migrations);
        let ordered_ids: Vec<u64> = sorted_migrations
            .into_iter()
            .map(|migration| migration.id)
            .collect();
        assert_eq!(ordered_ids, vec![1, 2, 3]);
    }

    #[test]
    fn evaluate_status_reports_applied_pending_and_drift() {
        let mut first_migration = sample_migration(1, "20261201-000001", "create_users");
        first_migration.checksum = "edited-sum".into();
        let second_migration = sample_migration(2, "20261201-000002", "create_posts");
        let migrations = vec![first_migration, second_migration];

        let applied_at = DateTime::parse_from_rfc3339("2026-12-02T10:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let mut applied_records = BTreeMap::new();
        applied_records.insert(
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

        let database_status = evaluate_status(1, &migrations, &applied_records, &[]);

        assert_eq!(database_status.applied.len(), 1);
        assert_eq!(database_status.applied[0].id, 1);
        assert!(database_status.applied[0].drifted);
        assert_eq!(
            database_status.applied[0].applied_at.as_deref(),
            Some("2026-12-02T10:00:00Z")
        );

        assert_eq!(database_status.pending.len(), 1);
        assert_eq!(database_status.pending[0].id, 2);

        assert_eq!(database_status.drifted.len(), 1);
        assert_eq!(database_status.drifted[0].applied_checksum, "original-sum");
        assert_eq!(database_status.drifted[0].current_checksum, "edited-sum");
    }

    #[test]
    fn select_rollback_target_picks_most_recently_applied_migration() {
        let first_migration = sample_migration(1, "20261201-000001", "create_users");
        let second_migration = sample_migration(2, "20261201-000002", "create_posts");
        let migrations = vec![first_migration, second_migration];

        let first_timestamp = DateTime::parse_from_rfc3339("2026-12-02T10:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let second_timestamp = DateTime::parse_from_rfc3339("2026-12-02T10:01:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);

        let mut applied_records = BTreeMap::new();
        applied_records.insert(
            1,
            AppliedRecord {
                migration_id: 1,
                ordering_key: "20261201-000001".into(),
                name: "create_users".into(),
                checksum: "sum-1".into(),
                state: "applied".into(),
                applied_at: Some(first_timestamp),
            },
        );
        applied_records.insert(
            2,
            AppliedRecord {
                migration_id: 2,
                ordering_key: "20261201-000002".into(),
                name: "create_posts".into(),
                checksum: "sum-2".into(),
                state: "applied".into(),
                applied_at: Some(second_timestamp),
            },
        );

        let rollback_target = select_rollback_target(&migrations, &applied_records)
            .expect("rollback target should be found");
        assert_eq!(rollback_target.id, 2);
    }

    #[test]
    fn select_rollback_target_returns_unprocessable_when_none_applied() {
        let migrations = vec![sample_migration(1, "20261201-000001", "create_users")];
        let applied_records = BTreeMap::new();

        let rollback_error = select_rollback_target(&migrations, &applied_records)
            .expect_err("empty history should fail");
        assert!(matches!(rollback_error, AppError::Unprocessable(_)));
    }

    #[test]
    fn interrupted_partial_migration_blocks_apply_and_hides_from_pending() {
        let migration = sample_migration(1, "20261206-000001", "create_tables");
        let migrations = vec![migration.clone()];

        let mut applied_records = BTreeMap::new();
        applied_records.insert(
            1,
            AppliedRecord {
                migration_id: 1,
                ordering_key: migration.ordering_key.clone(),
                name: migration.name.clone(),
                checksum: migration.checksum.clone(),
                state: "applying".into(),
                applied_at: None,
            },
        );

        let partial_report = InterruptedMigrationReport {
            id: 1,
            ordering_key: migration.ordering_key,
            name: migration.name,
            bookkeeping_state: "applying".into(),
            observed_state: ObservedState::Partial,
            found_objects: vec!["table users".into()],
            missing_objects: vec!["table posts".into()],
            repaired: false,
            message: "migration 1 (create_tables) is partially applied".into(),
        };

        let database_status = evaluate_status(
            1,
            &migrations,
            &applied_records,
            std::slice::from_ref(&partial_report),
        );
        assert!(database_status.pending.is_empty());
        assert_eq!(database_status.interrupted.len(), 1);
        assert_eq!(
            database_status.interrupted[0].observed_state,
            ObservedState::Partial
        );

        let conflict_error = ensure_no_interrupted_partial(&[partial_report])
            .expect_err("partial interrupted migration must return conflict");
        assert!(matches!(conflict_error, AppError::Conflict(_)));
    }

    #[test]
    fn select_rollback_target_breaks_timestamp_ties_by_ordering_key_and_id() {
        let first_migration = sample_migration(1, "20261207-000001", "first");
        let second_migration = sample_migration(2, "20261207-000002", "second");
        let migrations = vec![first_migration, second_migration];

        let shared_timestamp = DateTime::parse_from_rfc3339("2026-12-07T12:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);

        let mut applied_records = BTreeMap::new();
        applied_records.insert(
            1,
            AppliedRecord {
                migration_id: 1,
                ordering_key: "20261207-000001".into(),
                name: "first".into(),
                checksum: "sum-1".into(),
                state: "applied".into(),
                applied_at: Some(shared_timestamp),
            },
        );
        applied_records.insert(
            2,
            AppliedRecord {
                migration_id: 2,
                ordering_key: "20261207-000002".into(),
                name: "second".into(),
                checksum: "sum-2".into(),
                state: "applied".into(),
                applied_at: Some(shared_timestamp),
            },
        );

        let rollback_target = select_rollback_target(&migrations, &applied_records)
            .expect("tie-broken target should exist");
        assert_eq!(rollback_target.id, 2);
    }

    #[test]
    fn repaired_interrupted_migration_still_reports_checksum_drift() {
        let mut migration = sample_migration(1, "20261207-000001", "create_users");
        migration.checksum = "edited-sum".into();
        let migrations = vec![migration.clone()];

        let applied_at = DateTime::parse_from_rfc3339("2026-12-07T12:00:00Z")
            .expect("valid timestamp")
            .with_timezone(&Utc);
        let mut applied_records = BTreeMap::new();
        applied_records.insert(
            1,
            AppliedRecord {
                migration_id: 1,
                ordering_key: migration.ordering_key.clone(),
                name: migration.name.clone(),
                checksum: "original-sum".into(),
                state: "applied".into(),
                applied_at: Some(applied_at),
            },
        );

        let repaired_report = InterruptedMigrationReport {
            id: 1,
            ordering_key: migration.ordering_key,
            name: migration.name,
            bookkeeping_state: "applying".into(),
            observed_state: ObservedState::Applied,
            found_objects: vec!["table users".into()],
            missing_objects: Vec::new(),
            repaired: true,
            message: "repaired".into(),
        };

        let database_status = evaluate_status(1, &migrations, &applied_records, &[repaired_report]);
        assert_eq!(database_status.applied.len(), 1);
        assert_eq!(database_status.drifted.len(), 1);
        assert_eq!(database_status.interrupted.len(), 1);
        assert!(database_status.interrupted[0].repaired);
    }
}
