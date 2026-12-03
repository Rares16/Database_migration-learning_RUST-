use std::collections::{BTreeMap, HashSet};

use serde::Serialize;
use tokio_postgres::Client;

use crate::error::AppError;
use crate::migration::Migration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExpectedObject {
    Table(String),
    Column { table: String, column: String },
    Index(String),
}

impl ExpectedObject {
    pub fn label(&self) -> String {
        match self {
            Self::Table(name) => format!("table {name}"),
            Self::Column { table, column } => format!("column {table}.{column}"),
            Self::Index(name) => format!("index {name}"),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ObservedSchema {
    pub tables: HashSet<String>,
    pub columns: HashSet<(String, String)>,
    pub indexes: HashSet<String>,
}

impl ObservedSchema {
    pub fn contains(&self, obj: &ExpectedObject) -> bool {
        match obj {
            ExpectedObject::Table(name) => self.tables.contains(name),
            ExpectedObject::Column { table, column } => {
                self.columns.contains(&(table.clone(), column.clone()))
            }
            ExpectedObject::Index(name) => self.indexes.contains(name),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedState {
    Applied,
    Partial,
    NotApplied,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InterruptedMigrationReport {
    pub id: u64,
    pub ordering_key: String,
    pub name: String,
    pub bookkeeping_state: String,
    pub observed_state: ObservedState,
    pub found_objects: Vec<String>,
    pub missing_objects: Vec<String>,
    pub repaired: bool,
    pub message: String,
}

pub fn extract_expected_objects(sql: &str) -> Vec<ExpectedObject> {
    let mut objects = Vec::new();
    for statement in sql.split(';') {
        if let Some(obj) = parse_statement(statement)
            && !objects.contains(&obj)
        {
            objects.push(obj);
        }
    }
    objects
}

fn parse_statement(statement: &str) -> Option<ExpectedObject> {
    let tokens: Vec<&str> = statement.split_whitespace().collect();
    let upper: Vec<String> = tokens.iter().map(|t| t.to_ascii_uppercase()).collect();

    if upper.is_empty() {
        return None;
    }

    if upper[0] == "CREATE" {
        let mut idx = 1;
        if upper.get(idx).map(String::as_str) == Some("TEMP")
            || upper.get(idx).map(String::as_str) == Some("TEMPORARY")
        {
            idx += 1;
        }
        if upper.get(idx).map(String::as_str) == Some("TABLE") {
            idx += 1;
            if upper.get(idx..idx + 3) == Some(&["IF".into(), "NOT".into(), "EXISTS".into()][..]) {
                idx += 3;
            }
            let raw_name = tokens.get(idx)?;
            return Some(ExpectedObject::Table(normalize_ident(raw_name)));
        }

        idx = 1;
        if upper.get(idx).map(String::as_str) == Some("UNIQUE") {
            idx += 1;
        }
        if upper.get(idx).map(String::as_str) == Some("INDEX") {
            idx += 1;
            if upper.get(idx).map(String::as_str) == Some("CONCURRENTLY") {
                idx += 1;
            }
            if upper.get(idx..idx + 3) == Some(&["IF".into(), "NOT".into(), "EXISTS".into()][..]) {
                idx += 3;
            }
            let raw_name = tokens.get(idx)?;
            return Some(ExpectedObject::Index(normalize_ident(raw_name)));
        }
    }

    if upper.get(0..2) == Some(&["ALTER".into(), "TABLE".into()][..]) {
        let mut idx = 2;
        if upper.get(idx..idx + 2) == Some(&["IF".into(), "EXISTS".into()][..]) {
            idx += 2;
        }
        let table_raw = tokens.get(idx)?;
        idx += 1;
        if upper.get(idx).map(String::as_str) == Some("ADD") {
            idx += 1;
            if upper.get(idx).map(String::as_str) == Some("COLUMN") {
                idx += 1;
            }
            if upper.get(idx..idx + 3) == Some(&["IF".into(), "NOT".into(), "EXISTS".into()][..]) {
                idx += 3;
            }
            let col_raw = tokens.get(idx)?;
            return Some(ExpectedObject::Column {
                table: normalize_ident(table_raw),
                column: normalize_ident(col_raw),
            });
        }
    }

    None
}

fn normalize_ident(raw: &str) -> String {
    let trimmed = raw
        .split('(')
        .next()
        .unwrap_or("")
        .trim_end_matches([',', ';']);
    let last_segment = trimmed.rsplit('.').next().unwrap_or(trimmed);
    last_segment.trim_matches('"').to_ascii_lowercase()
}

pub fn assess_interrupted(
    migration: &Migration,
    bookkeeping_state: &str,
    schema: &ObservedSchema,
) -> InterruptedMigrationReport {
    let expected = extract_expected_objects(&migration.up);
    let mut found_objects = Vec::new();
    let mut missing_objects = Vec::new();

    for obj in &expected {
        if schema.contains(obj) {
            found_objects.push(obj.label());
        } else {
            missing_objects.push(obj.label());
        }
    }

    let (observed_state, message) = if expected.is_empty() {
        (
            ObservedState::NotApplied,
            format!(
                "migration {} ({}) was interrupted and has no inspectable DDL objects",
                migration.id, migration.name
            ),
        )
    } else if missing_objects.is_empty() {
        (
            ObservedState::Applied,
            format!(
                "migration {} ({}) was interrupted before bookkeeping completed, but all expected objects already exist: {}",
                migration.id,
                migration.name,
                found_objects.join(", ")
            ),
        )
    } else if found_objects.is_empty() {
        (
            ObservedState::NotApplied,
            format!(
                "migration {} ({}) was interrupted before applying; missing expected objects: {}",
                migration.id,
                migration.name,
                missing_objects.join(", ")
            ),
        )
    } else {
        (
            ObservedState::Partial,
            format!(
                "migration {} ({}) is partially applied; found [{}], missing [{}]",
                migration.id,
                migration.name,
                found_objects.join(", "),
                missing_objects.join(", ")
            ),
        )
    };

    InterruptedMigrationReport {
        id: migration.id,
        ordering_key: migration.ordering_key.clone(),
        name: migration.name.clone(),
        bookkeeping_state: bookkeeping_state.to_string(),
        observed_state,
        found_objects,
        missing_objects,
        repaired: false,
        message,
    }
}

pub async fn inspect_database_schema(client: &Client) -> Result<ObservedSchema, AppError> {
    let mut schema = ObservedSchema::default();

    let table_rows = client
        .query(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
            &[],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to inspect tables: {e}")))?;
    for row in table_rows {
        let name: String = row.get(0);
        schema.tables.insert(name.to_ascii_lowercase());
    }

    let column_rows = client
        .query(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public'",
            &[],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to inspect columns: {e}")))?;
    for row in column_rows {
        let table: String = row.get(0);
        let column: String = row.get(1);
        schema
            .columns
            .insert((table.to_ascii_lowercase(), column.to_ascii_lowercase()));
    }

    let index_rows = client
        .query(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'public'",
            &[],
        )
        .await
        .map_err(|e| AppError::Unprocessable(format!("failed to inspect indexes: {e}")))?;
    for row in index_rows {
        let index: String = row.get(0);
        schema.indexes.insert(index.to_ascii_lowercase());
    }

    Ok(schema)
}

pub fn interrupted_lookup(
    reports: &[InterruptedMigrationReport],
) -> BTreeMap<u64, InterruptedMigrationReport> {
    reports.iter().map(|r| (r.id, r.clone())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_migration(id: u64, up: &str) -> Migration {
        Migration {
            id,
            ordering_key: format!("20261203-{id:06}"),
            name: format!("m_{id}"),
            up: up.into(),
            down: "SELECT 1;".into(),
            checksum: format!("sum-{id}"),
        }
    }

    #[test]
    fn extract_expected_objects_parses_tables_columns_and_indexes() {
        let sql = r#"
            CREATE TABLE IF NOT EXISTS public."Users" (id int primary key);
            ALTER TABLE users ADD COLUMN IF NOT EXISTS email text;
            CREATE UNIQUE INDEX CONCURRENTLY idx_users_email ON users (email);
        "#;

        let objects = extract_expected_objects(sql);
        assert_eq!(
            objects,
            vec![
                ExpectedObject::Table("users".into()),
                ExpectedObject::Column {
                    table: "users".into(),
                    column: "email".into(),
                },
                ExpectedObject::Index("idx_users_email".into()),
            ]
        );
    }

    #[test]
    fn assess_interrupted_distinguishes_applied_partial_and_not_applied() {
        let migration = sample_migration(
            1,
            "CREATE TABLE users (id int); CREATE TABLE posts (id int);",
        );

        let mut full_schema = ObservedSchema::default();
        full_schema.tables.insert("users".into());
        full_schema.tables.insert("posts".into());
        let applied_report = assess_interrupted(&migration, "applying", &full_schema);
        assert_eq!(applied_report.observed_state, ObservedState::Applied);
        assert!(applied_report.missing_objects.is_empty());

        let mut partial_schema = ObservedSchema::default();
        partial_schema.tables.insert("users".into());
        let partial_report = assess_interrupted(&migration, "applying", &partial_schema);
        assert_eq!(partial_report.observed_state, ObservedState::Partial);
        assert_eq!(partial_report.found_objects, vec!["table users"]);
        assert_eq!(partial_report.missing_objects, vec!["table posts"]);

        let empty_schema = ObservedSchema::default();
        let not_applied_report = assess_interrupted(&migration, "applying", &empty_schema);
        assert_eq!(not_applied_report.observed_state, ObservedState::NotApplied);
        assert_eq!(
            not_applied_report.missing_objects,
            vec!["table users", "table posts"]
        );
    }
}
