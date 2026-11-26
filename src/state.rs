use std::sync::{Arc, Mutex};

pub type SharedState = Arc<Mutex<AppState>>;

pub fn shared() -> SharedState {
    Arc::new(Mutex::new(AppState::new()))
}

#[derive(Debug)]
pub struct AppState {
    #[allow(dead_code)]
    pub next_database_id: u64,
    #[allow(dead_code)]
    pub next_migration_id: u64,
}

impl AppState {
    pub fn new() -> Self {
        Self {
            next_database_id: 1,
            next_migration_id: 1,
        }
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

        let default_state = AppState::default();
        assert_eq!(default_state.next_database_id, 1);
        assert_eq!(default_state.next_migration_id, 1);
    }

    #[test]
    fn reset_restores_initial_state() {
        let mut state = AppState {
            next_database_id: 5,
            next_migration_id: 9,
        };

        state.reset();

        assert_eq!(state.next_database_id, 1);
        assert_eq!(state.next_migration_id, 1);
    }
}
