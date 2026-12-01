use std::fmt::Write as _;

use chrono::Utc;
use serde::Serialize;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Migration {
    pub id: u64,
    pub ordering_key: String,
    pub name: String,
    pub up: String,
    pub down: String,
    pub checksum: String,
}

pub fn compute_checksum(up: &str, down: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(up.as_bytes());
    hasher.update(b"\0");
    hasher.update(down.as_bytes());
    let digest = hasher.finalize();

    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

pub fn ordering_key_for(date_yyyymmdd: &str, id: u64) -> String {
    format!("{date_yyyymmdd}-{id:06}")
}

pub fn next_ordering_key(id: u64) -> String {
    let today = Utc::now().format("%Y%m%d").to_string();
    ordering_key_for(&today, id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_is_deterministic_and_sensitive_to_changes() {
        let a = compute_checksum("CREATE TABLE t (id int);", "DROP TABLE t;");
        let b = compute_checksum("CREATE TABLE t (id int);", "DROP TABLE t;");
        let edited_up = compute_checksum("CREATE TABLE t (id int, email text);", "DROP TABLE t;");
        let edited_down = compute_checksum("CREATE TABLE t (id int);", "DROP TABLE IF EXISTS t;");

        assert_eq!(a, b);
        assert_eq!(a.len(), 64);
        assert_ne!(a, edited_up);
        assert_ne!(a, edited_down);
    }

    #[test]
    fn ordering_key_is_stable_and_sortable_within_same_day() {
        let first = ordering_key_for("20261201", 1);
        let second = ordering_key_for("20261201", 2);
        let next_day = ordering_key_for("20261202", 3);

        assert_eq!(first, "20261201-000001");
        assert!(first < second);
        assert!(second < next_day);
    }
}
