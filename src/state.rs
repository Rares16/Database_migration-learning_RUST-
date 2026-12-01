use std::sync::{Arc, Mutex};

use serde::Serialize;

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
    #[allow(dead_code)]
    pub next_migration_id: u64,
    pub databases: Vec<Database>,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            next_database_id: 1,
            next_migration_id: 1,
            databases: Vec::new(),
        }
    }

    pub fn add_database(&mut self, name: String, dsn: String) -> Database {
        let id = self.next_database_id;
        self.next_database_id += 1;
        let database = Database { id, name, dsn };
        self.databases.push(database.clone());
        database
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

        let default_state = AppState::default();
        assert_eq!(default_state.next_database_id, 1);
        assert_eq!(default_state.next_migration_id, 1);
        assert!(default_state.databases.is_empty());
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
    }
}
