//! Reports what this binary is and which commit it was built from.
//!
//! Do not change the JSON field names: the marking script reads them and
//! compares `commit` against your repository.
//!
//! `ATAD_COMMIT` and `ATAD_BUILT_AT` are read at *compile* time. They are set
//! by the Dockerfile from build arguments the CI workflow supplies, so a local
//! `cargo build` simply reports "unknown" and that is fine.

use serde::Serialize;

#[derive(Serialize)]
pub struct Info {
    pub app: &'static str,
    pub version: &'static str,
    pub commit: &'static str,
    pub built_at: &'static str,
}

pub fn current() -> Info {
    Info {
        app: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
        commit: option_env!("ATAD_COMMIT").unwrap_or("unknown"),
        built_at: option_env!("ATAD_BUILT_AT").unwrap_or("unknown"),
    }
}

/// One line of JSON, exactly as the contract requires.
pub fn as_json() -> String {
    serde_json::to_string(&current()).expect("version info is always serializable")
}

#[cfg(test)]
mod tests {
    use super::*;

    // The marking script reads these fields. If this test fails, the contract
    // is broken and the build is not gradeable.
    #[test]
    fn version_reports_contract_fields() {
        let json = as_json();
        for field in ["\"app\"", "\"version\"", "\"commit\"", "\"built_at\""] {
            assert!(
                json.contains(field),
                "version output is missing {field}: {json}"
            );
        }
    }
}
