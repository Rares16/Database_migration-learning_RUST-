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

pub fn compute_checksum(up_sql: &str, down_sql: &str) -> String {
    let mut sha_hasher = Sha256::new();
    sha_hasher.update(up_sql.as_bytes());
    sha_hasher.update(b"\0");
    sha_hasher.update(down_sql.as_bytes());
    let digest_bytes = sha_hasher.finalize();

    let mut hex_checksum = String::with_capacity(digest_bytes.len() * 2);
    for digest_byte in digest_bytes {
        let _ = write!(hex_checksum, "{digest_byte:02x}");
    }
    hex_checksum
}

pub fn ordering_key_for(date_yyyymmdd: &str, migration_id: u64) -> String {
    format!("{date_yyyymmdd}-{migration_id:06}")
}

pub fn next_ordering_key(migration_id: u64) -> String {
    let utc_date = Utc::now().format("%Y%m%d").to_string();
    ordering_key_for(&utc_date, migration_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_is_deterministic_and_sensitive_to_changes() {
        let initial_sum = compute_checksum("CREATE TABLE t (id int);", "DROP TABLE t;");
        let repeated_sum = compute_checksum("CREATE TABLE t (id int);", "DROP TABLE t;");
        let edited_up_sum =
            compute_checksum("CREATE TABLE t (id int, email text);", "DROP TABLE t;");
        let edited_down_sum =
            compute_checksum("CREATE TABLE t (id int);", "DROP TABLE IF EXISTS t;");

        assert_eq!(initial_sum, repeated_sum);
        assert_eq!(initial_sum.len(), 64);
        assert_ne!(initial_sum, edited_up_sum);
        assert_ne!(initial_sum, edited_down_sum);
    }

    #[test]
    fn ordering_key_is_stable_and_sortable_within_same_day() {
        let first_key = ordering_key_for("20261201", 1);
        let second_key = ordering_key_for("20261201", 2);
        let next_day_key = ordering_key_for("20261202", 3);

        assert_eq!(first_key, "20261201-000001");
        assert!(first_key < second_key);
        assert!(second_key < next_day_key);
    }
}
