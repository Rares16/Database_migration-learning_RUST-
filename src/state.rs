use std::sync::{Arc, Mutex};

use serde::Serialize;

use crate::migration::{Migration, compute_checksum, next_ordering_key};

pub type SharedState = Arc<Mutex<AppState>>;

pub fn shared() -> SharedState {
    Arc::new(Mutex::new(AppState::new()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Database {
    pub id: u64,
    pub name: String,
    pub dsn: String,
}

#[derive(Debug)]
pub struct AppState {
    pub next_database_id: u64,
    pub next_migration_id: u64,
    pub databases: Vec<Database>,
    pub migrations: Vec<Migration>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            next_database_id: 1,
            next_migration_id: 1,
            databases: Vec::new(),
            migrations: Vec::new(),
        }
    }

    pub fn add_database(&mut self, database_name: String, database_dsn: String) -> Database {
        let assigned_id = self.next_database_id;
        self.next_database_id += 1;
        let registered_database = Database {
            id: assigned_id,
            name: database_name,
            dsn: database_dsn,
        };
        self.databases.push(registered_database.clone());
        registered_database
    }

    pub fn get_database(&self, database_id: u64) -> Option<Database> {
        self.databases
            .iter()
            .find(|database| database.id == database_id)
            .cloned()
    }

    pub fn add_migration(
        &mut self,
        migration_name: String,
        up_sql: String,
        down_sql: String,
    ) -> Migration {
        let assigned_id = self.next_migration_id;
        self.next_migration_id += 1;
        let ordering_key = next_ordering_key(assigned_id);
        let checksum = compute_checksum(&up_sql, &down_sql);
        let created_migration = Migration {
            id: assigned_id,
            ordering_key,
            name: migration_name,
            up: up_sql,
            down: down_sql,
            checksum,
        };
        self.migrations.push(created_migration.clone());
        created_migration
    }

    pub fn update_migration(
        &mut self,
        migration_id: u64,
        optional_name: Option<String>,
        up_sql: String,
        down_sql: String,
    ) -> Option<Migration> {
        let stored_migration = self
            .migrations
            .iter_mut()
            .find(|migration| migration.id == migration_id)?;
        if let Some(updated_name) = optional_name {
            stored_migration.name = updated_name;
        }
        stored_migration.checksum = compute_checksum(&up_sql, &down_sql);
        stored_migration.up = up_sql;
        stored_migration.down = down_sql;
        Some(stored_migration.clone())
    }

    pub fn reset(&mut self) {
        *self = Self::new();
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_and_default_start_ids_at_one() {
        let app_state = AppState::new();
        assert_eq!(app_state.next_database_id, 1);
        assert_eq!(app_state.next_migration_id, 1);
        assert!(app_state.databases.is_empty());
        assert!(app_state.migrations.is_empty());

        let default_state = AppState::default();
        assert_eq!(default_state.next_database_id, 1);
        assert_eq!(default_state.next_migration_id, 1);
        assert!(default_state.databases.is_empty());
        assert!(default_state.migrations.is_empty());
    }

    #[test]
    fn add_database_assigns_sequential_ids_and_reset_clears_them() {
        let mut app_state = AppState::new();

        let first_database =
            app_state.add_database("dev".into(), "postgres://localhost/dev".into());
        let second_database =
            app_state.add_database("staging".into(), "postgres://localhost/staging".into());

        assert_eq!(first_database.id, 1);
        assert_eq!(second_database.id, 2);
        assert_eq!(app_state.databases.len(), 2);

        app_state.reset();

        assert_eq!(app_state.next_database_id, 1);
        assert_eq!(app_state.next_migration_id, 1);
        assert!(app_state.databases.is_empty());
        assert!(app_state.migrations.is_empty());
    }

    #[test]
    fn add_and_update_migration_tracks_ordering_and_checksum() {
        let mut app_state = AppState::new();

        let created_migration = app_state.add_migration(
            "create_users".into(),
            "CREATE TABLE users (id int primary key);".into(),
            "DROP TABLE users;".into(),
        );
        assert_eq!(created_migration.id, 1);

        let updated_migration = app_state
            .update_migration(
                1,
                None,
                "CREATE TABLE users (id int primary key, email text);".into(),
                "DROP TABLE users;".into(),
            )
            .expect("migration 1 should exist");

        assert_eq!(updated_migration.id, 1);
        assert_eq!(updated_migration.name, "create_users");
        assert_eq!(
            updated_migration.ordering_key,
            created_migration.ordering_key
        );
        assert_ne!(updated_migration.checksum, created_migration.checksum);

        assert!(
            app_state
                .update_migration(99, None, "SELECT 1;".into(), "SELECT 1;".into())
                .is_none()
        );
    }
}
