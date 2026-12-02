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

    pub fn add_database(&mut self, name: String, dsn: String) -> Database {
        let id = self.next_database_id;
        self.next_database_id += 1;
        let database = Database { id, name, dsn };
        self.databases.push(database.clone());
        database
    }

    pub fn get_database(&self, id: u64) -> Option<Database> {
        self.databases.iter().find(|db| db.id == id).cloned()
    }

    pub fn add_migration(&mut self, name: String, up: String, down: String) -> Migration {
        let id = self.next_migration_id;
        self.next_migration_id += 1;
        let ordering_key = next_ordering_key(id);
        let checksum = compute_checksum(&up, &down);
        let migration = Migration {
            id,
            ordering_key,
            name,
            up,
            down,
            checksum,
        };
        self.migrations.push(migration.clone());
        migration
    }

    pub fn update_migration(
        &mut self,
        id: u64,
        name: Option<String>,
        up: String,
        down: String,
    ) -> Option<Migration> {
        let migration = self.migrations.iter_mut().find(|m| m.id == id)?;
        if let Some(new_name) = name {
            migration.name = new_name;
        }
        migration.checksum = compute_checksum(&up, &down);
        migration.up = up;
        migration.down = down;
        Some(migration.clone())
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
        let state = AppState::new();
        assert_eq!(state.next_database_id, 1);
        assert_eq!(state.next_migration_id, 1);
        assert!(state.databases.is_empty());
        assert!(state.migrations.is_empty());

        let default_state = AppState::default();
        assert_eq!(default_state.next_database_id, 1);
        assert_eq!(default_state.next_migration_id, 1);
        assert!(default_state.databases.is_empty());
        assert!(default_state.migrations.is_empty());
    }

    #[test]
    fn add_database_assigns_sequential_ids_and_reset_clears_them() {
        let mut state = AppState::new();

        let first = state.add_database("dev".into(), "postgres://localhost/dev".into());
        let second = state.add_database("staging".into(), "postgres://localhost/staging".into());

        assert_eq!(first.id, 1);
        assert_eq!(second.id, 2);
        assert_eq!(state.databases.len(), 2);

        state.reset();

        assert_eq!(state.next_database_id, 1);
        assert_eq!(state.next_migration_id, 1);
        assert!(state.databases.is_empty());
        assert!(state.migrations.is_empty());
    }

    #[test]
    fn add_and_update_migration_tracks_ordering_and_checksum() {
        let mut state = AppState::new();

        let created = state.add_migration(
            "create_users".into(),
            "CREATE TABLE users (id int primary key);".into(),
            "DROP TABLE users;".into(),
        );
        assert_eq!(created.id, 1);

        let updated = state
            .update_migration(
                1,
                None,
                "CREATE TABLE users (id int primary key, email text);".into(),
                "DROP TABLE users;".into(),
            )
            .expect("migration 1 should exist");

        assert_eq!(updated.id, 1);
        assert_eq!(updated.name, "create_users");
        assert_eq!(updated.ordering_key, created.ordering_key);
        assert_ne!(updated.checksum, created.checksum);

        assert!(
            state
                .update_migration(99, None, "SELECT 1;".into(), "SELECT 1;".into())
                .is_none()
        );
    }
}
