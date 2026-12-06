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
    View(String),
}

impl ExpectedObject {
    pub fn label(&self) -> String {
        match self {
            Self::Table(table_name) => format!("table {table_name}"),
            Self::Column { table, column } => format!("column {table}.{column}"),
            Self::Index(index_name) => format!("index {index_name}"),
            Self::View(view_name) => format!("view {view_name}"),
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ObservedSchema {
    pub tables: HashSet<String>,
    pub columns: HashSet<(String, String)>,
    pub indexes: HashSet<String>,
    pub views: HashSet<String>,
}

impl ObservedSchema {
    pub fn contains(&self, expected_object: &ExpectedObject) -> bool {
        match expected_object {
            ExpectedObject::Table(table_name) => self.tables.contains(table_name),
            ExpectedObject::Column { table, column } => {
                self.columns.contains(&(table.clone(), column.clone()))
            }
            ExpectedObject::Index(index_name) => self.indexes.contains(index_name),
            ExpectedObject::View(view_name) => self.views.contains(view_name),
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

type StatementParser = fn(&[&str], &[String]) -> Option<ExpectedObject>;

const DDL_PARSERS: &[StatementParser] = &[
    parse_create_table,
    parse_create_index,
    parse_create_view,
    parse_alter_table_add_column,
];

pub fn extract_expected_objects(up_sql: &str) -> Vec<ExpectedObject> {
    let cleaned_sql = strip_sql_comments(up_sql);
    let mut expected_objects = Vec::new();
    for sql_statement in cleaned_sql.split(';') {
        if let Some(parsed_object) = parse_statement(sql_statement)
            && !expected_objects.contains(&parsed_object)
        {
            expected_objects.push(parsed_object);
        }
    }
    expected_objects
}

fn strip_sql_comments(raw_sql: &str) -> String {
    let mut cleaned_sql = String::with_capacity(raw_sql.len());
    let sql_bytes = raw_sql.as_bytes();
    let mut byte_index = 0;

    while byte_index < sql_bytes.len() {
        if sql_bytes[byte_index] == b'-' && sql_bytes.get(byte_index + 1) == Some(&b'-') {
            byte_index += 2;
            while byte_index < sql_bytes.len() && sql_bytes[byte_index] != b'\n' {
                byte_index += 1;
            }
            cleaned_sql.push(' ');
        } else if sql_bytes[byte_index] == b'/' && sql_bytes.get(byte_index + 1) == Some(&b'*') {
            byte_index += 2;
            while byte_index + 1 < sql_bytes.len()
                && !(sql_bytes[byte_index] == b'*' && sql_bytes[byte_index + 1] == b'/')
            {
                byte_index += 1;
            }
            byte_index = (byte_index + 2).min(sql_bytes.len());
            cleaned_sql.push(' ');
        } else {
            let current_char = raw_sql[byte_index..]
                .chars()
                .next()
                .expect("char should exist at valid index");
            cleaned_sql.push(current_char);
            byte_index += current_char.len_utf8();
        }
    }

    cleaned_sql
}

fn parse_statement(sql_statement: &str) -> Option<ExpectedObject> {
    let raw_tokens: Vec<&str> = sql_statement.split_whitespace().collect();
    if raw_tokens.is_empty() {
        return None;
    }

    let uppercase_tokens: Vec<String> = raw_tokens
        .iter()
        .map(|token| token.to_ascii_uppercase())
        .collect();

    for parser_fn in DDL_PARSERS {
        if let Some(parsed_object) = parser_fn(&raw_tokens, &uppercase_tokens) {
            return Some(parsed_object);
        }
    }

    None
}

fn token_equals(uppercase_tokens: &[String], index: usize, keyword: &str) -> bool {
    uppercase_tokens.get(index).map(String::as_str) == Some(keyword)
}

fn skip_if_not_exists(uppercase_tokens: &[String], index: usize) -> usize {
    if token_equals(uppercase_tokens, index, "IF")
        && token_equals(uppercase_tokens, index + 1, "NOT")
        && token_equals(uppercase_tokens, index + 2, "EXISTS")
    {
        return index + 3;
    }
    index
}

fn skip_if_exists(uppercase_tokens: &[String], index: usize) -> usize {
    if token_equals(uppercase_tokens, index, "IF")
        && token_equals(uppercase_tokens, index + 1, "EXISTS")
    {
        return index + 2;
    }
    index
}

fn parse_create_table(raw_tokens: &[&str], uppercase_tokens: &[String]) -> Option<ExpectedObject> {
    if !token_equals(uppercase_tokens, 0, "CREATE") {
        return None;
    }

    let mut token_index = 1;
    if token_equals(uppercase_tokens, token_index, "TEMP")
        || token_equals(uppercase_tokens, token_index, "TEMPORARY")
    {
        token_index += 1;
    }
    if !token_equals(uppercase_tokens, token_index, "TABLE") {
        return None;
    }

    token_index = skip_if_not_exists(uppercase_tokens, token_index + 1);
    let table_token = raw_tokens.get(token_index)?;
    Some(ExpectedObject::Table(normalize_ident(table_token)))
}

fn parse_create_index(raw_tokens: &[&str], uppercase_tokens: &[String]) -> Option<ExpectedObject> {
    if !token_equals(uppercase_tokens, 0, "CREATE") {
        return None;
    }

    let mut token_index = 1;
    if token_equals(uppercase_tokens, token_index, "UNIQUE") {
        token_index += 1;
    }
    if !token_equals(uppercase_tokens, token_index, "INDEX") {
        return None;
    }

    token_index += 1;
    if token_equals(uppercase_tokens, token_index, "CONCURRENTLY") {
        token_index += 1;
    }
    token_index = skip_if_not_exists(uppercase_tokens, token_index);

    let index_token = raw_tokens.get(token_index)?;
    Some(ExpectedObject::Index(normalize_ident(index_token)))
}

fn parse_create_view(raw_tokens: &[&str], uppercase_tokens: &[String]) -> Option<ExpectedObject> {
    if !token_equals(uppercase_tokens, 0, "CREATE") {
        return None;
    }

    let mut token_index = 1;
    if token_equals(uppercase_tokens, token_index, "OR")
        && token_equals(uppercase_tokens, token_index + 1, "REPLACE")
    {
        token_index += 2;
    }
    if !token_equals(uppercase_tokens, token_index, "VIEW") {
        return None;
    }

    token_index = skip_if_not_exists(uppercase_tokens, token_index + 1);
    let view_token = raw_tokens.get(token_index)?;
    Some(ExpectedObject::View(normalize_ident(view_token)))
}

fn parse_alter_table_add_column(
    raw_tokens: &[&str],
    uppercase_tokens: &[String],
) -> Option<ExpectedObject> {
    if !token_equals(uppercase_tokens, 0, "ALTER") || !token_equals(uppercase_tokens, 1, "TABLE") {
        return None;
    }

    let mut token_index = skip_if_exists(uppercase_tokens, 2);
    let table_token = raw_tokens.get(token_index)?;
    token_index += 1;

    if !token_equals(uppercase_tokens, token_index, "ADD") {
        return None;
    }
    token_index += 1;
    if token_equals(uppercase_tokens, token_index, "COLUMN") {
        token_index += 1;
    }
    token_index = skip_if_not_exists(uppercase_tokens, token_index);

    let column_token = raw_tokens.get(token_index)?;
    Some(ExpectedObject::Column {
        table: normalize_ident(table_token),
        column: normalize_ident(column_token),
    })
}

fn normalize_ident(raw_identifier: &str) -> String {
    let without_paren = raw_identifier
        .split('(')
        .next()
        .unwrap_or("")
        .trim_end_matches([',', ';']);
    let unqualified_name = without_paren.rsplit('.').next().unwrap_or(without_paren);
    unqualified_name.trim_matches('"').to_ascii_lowercase()
}

pub fn assess_interrupted(
    migration: &Migration,
    bookkeeping_state: &str,
    observed_schema: &ObservedSchema,
) -> InterruptedMigrationReport {
    let expected_objects = extract_expected_objects(&migration.up);
    let mut found_objects = Vec::new();
    let mut missing_objects = Vec::new();

    for expected_object in &expected_objects {
        if observed_schema.contains(expected_object) {
            found_objects.push(expected_object.label());
        } else {
            missing_objects.push(expected_object.label());
        }
    }

    let (observed_state, status_message) = determine_observed_state(
        migration,
        &expected_objects,
        &found_objects,
        &missing_objects,
    );

    InterruptedMigrationReport {
        id: migration.id,
        ordering_key: migration.ordering_key.clone(),
        name: migration.name.clone(),
        bookkeeping_state: bookkeeping_state.to_string(),
        observed_state,
        found_objects,
        missing_objects,
        repaired: false,
        message: status_message,
    }
}

fn determine_observed_state(
    migration: &Migration,
    expected_objects: &[ExpectedObject],
    found_objects: &[String],
    missing_objects: &[String],
) -> (ObservedState, String) {
    if expected_objects.is_empty() {
        return (
            ObservedState::NotApplied,
            format!(
                "migration {} ({}) was interrupted and has no inspectable DDL objects",
                migration.id, migration.name
            ),
        );
    }
    if missing_objects.is_empty() {
        return (
            ObservedState::Applied,
            format!(
                "migration {} ({}) was interrupted before bookkeeping completed, but all expected objects already exist: {}",
                migration.id,
                migration.name,
                found_objects.join(", ")
            ),
        );
    }
    if found_objects.is_empty() {
        return (
            ObservedState::NotApplied,
            format!(
                "migration {} ({}) was interrupted before applying; missing expected objects: {}",
                migration.id,
                migration.name,
                missing_objects.join(", ")
            ),
        );
    }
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
}

pub async fn inspect_database_schema(postgres_client: &Client) -> Result<ObservedSchema, AppError> {
    let tables = load_public_tables(postgres_client).await?;
    let columns = load_public_columns(postgres_client).await?;
    let indexes = load_public_indexes(postgres_client).await?;
    let views = load_public_views(postgres_client).await?;

    Ok(ObservedSchema {
        tables,
        columns,
        indexes,
        views,
    })
}

async fn load_public_views(postgres_client: &Client) -> Result<HashSet<String>, AppError> {
    let view_rows = postgres_client
        .query(
            "SELECT table_name FROM information_schema.views WHERE table_schema = 'public'",
            &[],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to inspect views: {query_error}"))
        })?;

    let mut public_views = HashSet::new();
    for view_row in view_rows {
        let view_name: String = view_row.get(0);
        public_views.insert(view_name.to_ascii_lowercase());
    }
    Ok(public_views)
}

async fn load_public_tables(postgres_client: &Client) -> Result<HashSet<String>, AppError> {
    let table_rows = postgres_client
        .query(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'",
            &[],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to inspect tables: {query_error}"))
        })?;

    let mut public_tables = HashSet::new();
    for table_row in table_rows {
        let table_name: String = table_row.get(0);
        public_tables.insert(table_name.to_ascii_lowercase());
    }
    Ok(public_tables)
}

async fn load_public_columns(
    postgres_client: &Client,
) -> Result<HashSet<(String, String)>, AppError> {
    let column_rows = postgres_client
        .query(
            "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public'",
            &[],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to inspect columns: {query_error}"))
        })?;

    let mut public_columns = HashSet::new();
    for column_row in column_rows {
        let table_name: String = column_row.get(0);
        let column_name: String = column_row.get(1);
        public_columns.insert((
            table_name.to_ascii_lowercase(),
            column_name.to_ascii_lowercase(),
        ));
    }
    Ok(public_columns)
}

async fn load_public_indexes(postgres_client: &Client) -> Result<HashSet<String>, AppError> {
    let index_rows = postgres_client
        .query(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'public'",
            &[],
        )
        .await
        .map_err(|query_error| {
            AppError::Unprocessable(format!("failed to inspect indexes: {query_error}"))
        })?;

    let mut public_indexes = HashSet::new();
    for index_row in index_rows {
        let index_name: String = index_row.get(0);
        public_indexes.insert(index_name.to_ascii_lowercase());
    }
    Ok(public_indexes)
}

pub fn interrupted_lookup(
    interrupted_reports: &[InterruptedMigrationReport],
) -> BTreeMap<u64, InterruptedMigrationReport> {
    interrupted_reports
        .iter()
        .map(|interrupted_report| (interrupted_report.id, interrupted_report.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_migration(migration_id: u64, up_sql: &str) -> Migration {
        Migration {
            id: migration_id,
            ordering_key: format!("20261203-{migration_id:06}"),
            name: format!("migration_{migration_id}"),
            up: up_sql.into(),
            down: "SELECT 1;".into(),
            checksum: format!("sum-{migration_id}"),
        }
    }

    #[test]
    fn extract_expected_objects_parses_tables_columns_and_indexes() {
        let up_sql = r#"
            -- header comment
            CREATE TABLE IF NOT EXISTS public."Users" (id int primary key);
            /* inline block comment */
            ALTER TABLE users ADD COLUMN IF NOT EXISTS email text;
            CREATE UNIQUE INDEX CONCURRENTLY idx_users_email ON users (email);
            CREATE OR REPLACE VIEW active_users AS SELECT id FROM users;
        "#;

        let extracted_objects = extract_expected_objects(up_sql);
        assert_eq!(
            extracted_objects,
            vec![
                ExpectedObject::Table("users".into()),
                ExpectedObject::Column {
                    table: "users".into(),
                    column: "email".into(),
                },
                ExpectedObject::Index("idx_users_email".into()),
                ExpectedObject::View("active_users".into()),
            ]
        );
    }

    #[test]
    fn assess_interrupted_distinguishes_applied_partial_and_not_applied() {
        let migration = sample_migration(
            1,
            "CREATE TABLE users (id int); CREATE TABLE posts (id int);",
        );

        let mut complete_schema = ObservedSchema::default();
        complete_schema.tables.insert("users".into());
        complete_schema.tables.insert("posts".into());
        let applied_report = assess_interrupted(&migration, "applying", &complete_schema);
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
